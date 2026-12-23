//! Checks the fetch-plan wire vectors in `test-vectors/fetch-plan-v1/`.
//!
//! Core writes the fetch plan and its composition; the model runner decodes
//! them and both sides hash the composition. These tests make the checked-in
//! bytes self-consistent, so the runner can build against the files alone:
//!
//! - every `.jcs` file hashes (SHA-256, lowercase hex) to its `.sha256` file;
//! - every pretty `.json` file canonicalises (RFC 8785, independent of the
//!   Python generator) to exactly its `.jcs` bytes;
//! - the RFC 8785 code here reproduces every case of the tool-provider
//!   contract's own composition-digest vectors (copied from the CortexKit
//!   `commons` repository, which owns that contract, and pinned by SHA-256), so both sides of the digest provably canonicalise the
//!   same way;
//! - every plan embeds a composition file and that file's digest;
//! - every `pf:` call key passes subc-protocol's own `call_key` validator;
//! - the producer rules the README states hold for every plan.
//!
//! Changing one byte of any `.jcs` or `.sha256` file fails
//! `every_jcs_file_hashes_to_its_digest_file`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use prefrontal_core::rfc8785::{canonical_json, sha256_hex_utf8};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::tool_call::{validate_call_key, ToolCallRequest};

/// The longest relay record id: `pf:` plus the id must fit the 256-byte
/// `call_key` bound.
const RECORD_ID_MAX_LEN: usize = 253;

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/fetch-plan-v1")
}

fn read_json(path: &Path) -> Value {
    let text =
        fs::read_to_string(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("parse {}: {error}", path.display()))
}

fn files_with_extension(folder: &str, extension: &str) -> Vec<PathBuf> {
    let dir = vectors_dir().join(folder);
    let mut files: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap_or_else(|error| panic!("list {}: {error}", dir.display()))
        .map(|entry| entry.expect("directory entry").path())
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some(extension))
        .collect();
    files.sort();
    files
}

#[test]
fn fetch_plan_compositions_pin_capability_tiers() {
    for triple in triples("compositions") {
        for provider in triple.pretty["providers"].as_array().unwrap() {
            for tool in provider["tools"].as_array().unwrap() {
                let expected = match (
                    provider["provider"].as_str().unwrap(),
                    tool["name"].as_str().unwrap(),
                ) {
                    ("prefrontal-core", "browser_use") => {
                        json!(["browser.use/v1", "cerebellum:browser.use/v1"])
                    }
                    ("prefrontal-core", "computer_use") => {
                        json!(["cerebellum:computer.use/v1", "computer.use/v1"])
                    }
                    ("prefrontal-core" | "plexus", "web_search") => json!(["plexus:web.search/v1"]),
                    ("magic-context", "ctx_reduce") => json!(["magic-context:context.reduce/v1"]),
                    ("magic-context", "ctx_memory") => json!(["magic-context:memory.write/v1"]),
                    ("magic-context", "ctx_note") => json!(["magic-context:notes/v1"]),
                    ("magic-context", "ctx_search") => json!(["magic-context:archive.search/v1"]),
                    ("aft", "bash_status") => json!(["shell.exec/v1"]),
                    _ => continue,
                };
                assert_eq!(
                    tool["capabilities"], expected,
                    "{}: {}",
                    triple.name, tool["name"]
                );
            }
        }
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A digested vector: the pretty JSON, its exact canonical bytes and the
/// SHA-256 of those bytes, stored side by side under one stem.
struct Triple {
    name: String,
    pretty: Value,
    jcs: Vec<u8>,
    digest: String,
}

fn triples(folder: &str) -> Vec<Triple> {
    files_with_extension(folder, "json")
        .into_iter()
        .map(|pretty_path| {
            let name = pretty_path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .expect("utf-8 file stem")
                .to_string();
            let jcs_path = pretty_path.with_extension("jcs");
            let digest_path = pretty_path.with_extension("sha256");
            let jcs = fs::read(&jcs_path)
                .unwrap_or_else(|error| panic!("{folder}/{name}: missing .jcs file: {error}"));
            let digest = fs::read_to_string(&digest_path)
                .unwrap_or_else(|error| panic!("{folder}/{name}: missing .sha256 file: {error}"));
            Triple {
                name,
                pretty: read_json(&pretty_path),
                jcs,
                digest,
            }
        })
        .collect()
}

fn compositions() -> Vec<Triple> {
    let all = triples("compositions");
    assert!(
        all.len() >= 7,
        "expected at least 7 compositions, found {}",
        all.len()
    );
    all
}

fn plans() -> Vec<Triple> {
    let all = triples("plans");
    assert!(
        all.len() >= 8,
        "expected at least 8 plans, found {}",
        all.len()
    );
    all
}

/// The ECMAScript `Number.prototype.toString` form RFC 8785 requires for a
/// number: shortest round-trip digits, positional between 1e-6 and 1e21,
/// exponent form (`1e+30`, `1.5e-7`) outside, and `0` for negative zero.
/// Every JSON number is treated as an IEEE 754 double, as RFC 8785 does.
fn es_number(value: f64) -> String {
    assert!(value.is_finite(), "RFC 8785 has no form for {value}");
    if value == 0.0 {
        return "0".to_string();
    }
    // `{:e}` writes the shortest digits that round-trip, as `d.ddde<exp>`.
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').expect("exponent form");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let k = digits.len() as i32;
    let n = exponent.parse::<i32>().expect("exponent") + 1;
    let body = if k <= n && n <= 21 {
        format!("{digits}{}", "0".repeat((n - k) as usize))
    } else if 0 < n && n <= 21 {
        format!("{}.{}", &digits[..n as usize], &digits[n as usize..])
    } else if -6 < n && n <= 0 {
        format!("0.{}{digits}", "0".repeat((-n) as usize))
    } else {
        let e = n - 1;
        let sign = if e < 0 { '-' } else { '+' };
        let mantissa = if k == 1 {
            digits.clone()
        } else {
            format!("{}.{}", &digits[..1], &digits[1..])
        };
        format!("{mantissa}e{sign}{}", e.abs())
    };
    if value < 0.0 {
        format!("-{body}")
    } else {
        body
    }
}

fn push_jcs_string(out: &mut String, text: &str) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{09}' => out.push_str("\\t"),
            '\u{0a}' => out.push_str("\\n"),
            '\u{0c}' => out.push_str("\\f"),
            '\u{0d}' => out.push_str("\\r"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Full RFC 8785 for any JSON value, written here because the vectors from
/// commons include numbers in exponent form, which
/// `prefrontal_core::rfc8785` deliberately refuses.
fn jcs(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::Number(number) => out.push_str(&es_number(number.as_f64().expect("f64"))),
        Value::String(text) => push_jcs_string(out, text),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                jcs(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            // Member names sort by UTF-16 code units, the ECMAScript order.
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (index, key) in keys.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                push_jcs_string(out, key);
                out.push(':');
                jcs(&map[key.as_str()], out);
            }
            out.push('}');
        }
    }
}

/// RFC 8785 bytes of `value`. Wherever prefrontal-core's shared
/// `rfc8785::canonical_json` accepts the value, its output must be identical,
/// so a digest core computes with it can never differ from these vectors.
fn canonical(value: &Value, what: &str) -> String {
    let mut out = String::new();
    jcs(value, &mut out);
    if let Ok(shared) = canonical_json(value) {
        assert_eq!(shared, out, "{what}: prefrontal_core::rfc8785 disagrees");
    }
    out
}

#[test]
fn every_jcs_file_hashes_to_its_digest_file() {
    for (folder, triple) in compositions()
        .into_iter()
        .map(|t| ("compositions", t))
        .chain(plans().into_iter().map(|t| ("plans", t)))
        .chain(
            triples("catalog-requests")
                .into_iter()
                .map(|t| ("catalog-requests", t)),
        )
    {
        let what = format!("{folder}/{}", triple.name);
        assert!(
            triple.digest.len() == 64
                && triple
                    .digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
            "{what}.sha256 must be exactly 64 lowercase hex characters, got {:?}",
            triple.digest
        );
        assert_eq!(
            sha256_hex(&triple.jcs),
            triple.digest,
            "{what}: SHA-256 of the .jcs bytes differs from the .sha256 file"
        );
    }
}

#[test]
fn every_pretty_file_canonicalises_to_its_jcs_bytes() {
    for (folder, triple) in compositions()
        .into_iter()
        .map(|t| ("compositions", t))
        .chain(plans().into_iter().map(|t| ("plans", t)))
        .chain(
            triples("catalog-requests")
                .into_iter()
                .map(|t| ("catalog-requests", t)),
        )
    {
        let what = format!("{folder}/{}", triple.name);
        let text = canonical(&triple.pretty, &what);
        assert_eq!(
            text.as_bytes(),
            triple.jcs.as_slice(),
            "{what}: RFC 8785 bytes of the pretty JSON differ from the .jcs file"
        );
        assert_eq!(sha256_hex_utf8(&text), triple.digest, "{what}");
    }
}

#[test]
fn every_plan_embeds_a_composition_file_and_its_digest() {
    let by_digest: BTreeMap<String, Triple> = compositions()
        .into_iter()
        .map(|triple| (triple.digest.clone(), triple))
        .collect();
    for plan in plans() {
        let what = format!("plans/{}", plan.name);
        let stated = plan.pretty["composition_digest"]
            .as_str()
            .unwrap_or_else(|| panic!("{what}: composition_digest must be a string"));
        let composition_bytes = canonical(&plan.pretty["composition"], &what);
        assert_eq!(
            sha256_hex_utf8(&composition_bytes),
            stated,
            "{what}: composition_digest is not the digest of the embedded composition"
        );
        let file = by_digest
            .get(stated)
            .unwrap_or_else(|| panic!("{what}: no composition file has digest {stated}"));
        assert_eq!(
            composition_bytes.as_bytes(),
            file.jcs.as_slice(),
            "{what}: embedded composition differs from compositions/{}",
            file.name
        );
    }
}

fn plan_items(plan: &Value) -> Vec<(&'static str, &Value)> {
    let mut items = Vec::new();
    for list in ["tool_items", "system_text_items", "step_transform_items"] {
        for item in plan[list]
            .as_array()
            .unwrap_or_else(|| panic!("{list} must be an array"))
        {
            items.push((list, item));
        }
    }
    if let Some(item) = plan.get("compaction_item") {
        items.push(("compaction_item", item));
    }
    items
}

fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .expect("array of strings")
        .iter()
        .map(|item| item.as_str().expect("string").to_string())
        .collect()
}

fn assert_strictly_sorted(values: &[String], what: &str) {
    for pair in values.windows(2) {
        assert!(
            pair[0].as_bytes() < pair[1].as_bytes(),
            "{what}: {:?} must sort before {:?} with no repeats",
            pair[0],
            pair[1]
        );
    }
}

#[test]
fn every_plan_follows_the_core_producer_rules() {
    let allowed_plan_keys: BTreeSet<&str> = [
        "tool_items",
        "system_text_items",
        "compaction_item",
        "step_transform_items",
        "composition",
        "composition_digest",
    ]
    .into_iter()
    .collect();
    for plan in plans() {
        let what = format!("plans/{}", plan.name);
        let body = &plan.pretty;
        for key in body.as_object().expect("plan object").keys() {
            assert!(
                allowed_plan_keys.contains(key.as_str()),
                "{what}: unexpected key {key}"
            );
        }

        // Items always carry provider and params; a preset is sent only when
        // the default catalog lists it. `optional` only on tool
        // and system-text items and only as `true`; `subscriptions` only on
        // step-transform items. A provider appears at most once per list.
        let mut plan_providers = BTreeSet::new();
        let mut seen_per_list: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
        for (list, item) in plan_items(body) {
            let provider = item["provider"]
                .as_str()
                .expect("provider string")
                .to_string();
            assert!(
                item.get("preset")
                    .is_none_or(|preset| preset.as_str().is_some_and(|preset| !preset.is_empty())),
                "{what}: {list} preset must be absent or a nonempty string"
            );
            assert!(
                item["params"].is_object(),
                "{what}: {list} params must be an object"
            );
            if let Some(optional) = item.get("optional") {
                assert!(
                    matches!(list, "tool_items" | "system_text_items"),
                    "{what}: only tool and system-text items may be optional"
                );
                assert_eq!(
                    optional,
                    &Value::Bool(true),
                    "{what}: `optional` is omitted unless true"
                );
            }
            assert_eq!(
                item.get("subscriptions").is_some(),
                list == "step_transform_items",
                "{what}: subscriptions belong to step-transform items only"
            );
            assert!(
                seen_per_list
                    .entry(list)
                    .or_default()
                    .insert(provider.clone()),
                "{what}: {provider} appears twice in {list}"
            );
            plan_providers.insert(provider);
        }

        let steps = body["step_transform_items"].as_array().unwrap();
        // Core, as producer, always serializes the composition's step list,
        // `[]` when empty, identical to the plan's (consumers also accept it
        // omitted, but core never omits it).
        assert_eq!(
            body["composition"].get("step_transform_items"),
            Some(&body["step_transform_items"]),
            "{what}: the composition carries the plan's step list, `[]` when empty, and frozen subscriptions are hashed"
        );
        for item in steps {
            for subscription in item["subscriptions"].as_array().unwrap() {
                assert!(
                    matches!(
                        subscription["on_unavailable"].as_str(),
                        Some("pass" | "refuse")
                    ),
                    "{what}: policy"
                );
                assert!(
                    subscription["budget_ms"].as_u64().is_some_and(|ms| ms > 0),
                    "{what}: budget"
                );
                if subscription["hook"] == "pre_tool" {
                    assert_eq!(
                        subscription["ops"],
                        json!([]),
                        "{what}: pre_tool answers by phase"
                    );
                }
            }
        }

        // Prefrontal's text comes first and is never optional.
        let first_text = &body["system_text_items"][0];
        assert_eq!(
            first_text["provider"], "prefrontal-core",
            "{what}: core text first"
        );
        assert!(
            first_text.get("optional").is_none(),
            "{what}: core's text item is never optional"
        );

        // The composition lists every plan provider exactly once and nothing
        // else, sorted by module id, tools by name, tags bytewise.
        let providers = body["composition"]["providers"]
            .as_array()
            .expect("providers");
        let ids: Vec<String> = providers
            .iter()
            .map(|entry| entry["provider"].as_str().expect("provider id").to_string())
            .collect();
        assert_strictly_sorted(&ids, &format!("{what}: composition providers"));
        assert_eq!(
            ids.iter().cloned().collect::<BTreeSet<_>>(),
            plan_providers,
            "{what}: composition providers must be exactly the plan providers"
        );
        let mut owners: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for entry in providers {
            let id = entry["provider"].as_str().unwrap().to_string();
            let tools = entry["tools"].as_array().expect("tools array");
            let names: Vec<String> = tools
                .iter()
                .map(|tool| tool["name"].as_str().expect("tool name").to_string())
                .collect();
            assert_strictly_sorted(&names, &format!("{what}: {id} tools"));
            for tool in tools {
                assert_eq!(
                    tool.as_object().unwrap().len(),
                    if plan.name == "optional-tool-two-phase" && tool.get("extension").is_some() {
                        3
                    } else {
                        2
                    },
                    "{what}: tool is {{name, capabilities}}"
                );
                assert_strictly_sorted(
                    &strings(&tool["capabilities"]),
                    &format!("{what}: {id} {} capabilities", tool["name"]),
                );
            }
            let has_tool_item = seen_per_list
                .get("tool_items")
                .is_some_and(|set| set.contains(&id));
            if !has_tool_item {
                assert!(
                    names.is_empty(),
                    "{what}: {id} has no tool item, so its tool list is empty"
                );
            }
            for name in names {
                owners.entry(name).or_default().push(id.clone());
            }
        }

        // Core's Broca tool item excludes `web_search`, because Broca
        // sessions reach Plexus's `web_search` directly and two tools with one
        // name refuse admission. Only `broca-head-plexus-no-exclude` drops the
        // exclusion, to show that collision.
        let core_tool_item = body["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "prefrontal-core");
        let collisions: Vec<_> = owners.iter().filter(|(_, ids)| ids.len() > 1).collect();
        if plan.name == "broca-head-plexus-no-exclude" {
            assert_eq!(core_tool_item.unwrap()["params"], serde_json::json!({}));
            assert_eq!(
                collisions.len(),
                1,
                "{what}: exactly the web_search collision"
            );
            assert_eq!(collisions[0].0, "web_search");
        } else {
            assert!(
                collisions.is_empty(),
                "{what}: tool-name collision {collisions:?}"
            );
            if let Some(item) = core_tool_item {
                assert_eq!(
                    item["params"]["exclude"],
                    serde_json::json!(["web_search"]),
                    "{what}"
                );
            }
        }
    }
}

fn plan_named(name: &str) -> Triple {
    plans()
        .into_iter()
        .find(|plan| plan.name == name)
        .unwrap_or_else(|| panic!("plans/{name} missing"))
}

#[test]
fn reordering_system_text_keeps_the_composition_digest_and_changes_plan_identity() {
    let head = plan_named("broca-head");
    let reordered = plan_named("broca-head-text-reordered");
    assert_eq!(
        head.pretty["composition_digest"], reordered.pretty["composition_digest"],
        "the composition does not depend on plan order"
    );
    assert_ne!(
        head.digest, reordered.digest,
        "system-text order is part of the plan identity"
    );
    assert_ne!(
        head.pretty["system_text_items"],
        reordered.pretty["system_text_items"]
    );
}

#[test]
fn fetch_plan_broca_heads_use_head_and_non_compacting_magic_context_tools() {
    for name in [
        "broca-head",
        "broca-head-no-compaction",
        "broca-head-text-reordered",
        "broca-head-plexus-direct",
        "broca-head-plexus-no-exclude",
        "broca-head-optional-text",
    ] {
        let head = plan_named(name);
        assert!(head.pretty.get("compaction_item").is_none(), "{name}");
        for role in ["tool_items", "system_text_items"] {
            let aft = head.pretty[role]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["provider"] == "aft")
                .unwrap();
            assert_eq!(aft["preset"], "head", "{name}: {role}");
        }
        for role in ["tool_items", "system_text_items"] {
            let mc = head.pretty[role]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["provider"] == "magic-context")
                .unwrap();
            assert_eq!(mc["preset"], "head", "{name}: {role}");
        }
        assert_eq!(head.pretty["step_transform_items"], json!([]));
        assert_eq!(
            head.pretty["composition"]["step_transform_items"],
            json!([])
        );
        let mc = head.pretty["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|provider| provider["provider"] == "magic-context")
            .unwrap();
        let names: Vec<&str> = mc["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            vec!["ctx_memory", "ctx_note", "ctx_search"],
            "{name}"
        );
        assert_eq!(sha256_hex(&head.jcs), head.digest, "{name}");
        assert_eq!(canonical(&head.pretty, name).as_bytes(), head.jcs);
    }
}

/// Inspect emitted plans themselves, including embedded send and admission
/// copies, rather than only the canonical bytes or generator's source values.
fn every_vector_plan() -> Vec<(String, Value)> {
    fn collect(value: &Value, what: &str, result: &mut Vec<(String, Value)>) {
        if value.get("tool_items").is_some() && value.get("composition").is_some() {
            result.push((what.to_owned(), value.clone()));
            return;
        }
        if let Some(object) = value.as_object() {
            for (key, child) in object {
                collect(child, &format!("{what}.{key}"), result);
            }
        } else if let Some(array) = value.as_array() {
            for (index, child) in array.iter().enumerate() {
                collect(child, &format!("{what}[{index}]"), result);
            }
        }
    }
    let mut result = Vec::new();
    for folder in ["plans", "sends", "admission"] {
        for path in files_with_extension(folder, "json") {
            let label = path
                .to_string_lossy()
                .replace(std::path::MAIN_SEPARATOR, "/");
            collect(&read_json(&path), &label, &mut result);
        }
    }
    assert!(
        result.len() > plans().len(),
        "embedded plan copies must be checked too"
    );
    result
}

#[test]
fn fetch_plan_every_vector_item_uses_role_presets_or_omits_preset() {
    for (what, plan) in every_vector_plan() {
        for (list, item) in plan_items(&plan) {
            assert!(
                item.get("preset").is_none()
                    || matches!(item["preset"].as_str(), Some("head" | "worker" | "reader")),
                "{what}: {list} {} has non-role preset {}",
                item["provider"],
                item["preset"]
            );
            assert!(
                item.get("compacts").is_none(),
                "{what}: compaction is a composition fact, not an item flag"
            );
        }
        for item in plan["composition"]["step_transform_items"]
            .as_array()
            .unwrap()
        {
            assert!(
                item.get("preset").is_none()
                    || matches!(item["preset"].as_str(), Some("head" | "worker" | "reader")),
                "{what}: composed step preset"
            );
        }
    }
    for composition in compositions() {
        for item in composition.pretty["step_transform_items"]
            .as_array()
            .unwrap()
        {
            assert!(
                item.get("preset").is_none()
                    || matches!(item["preset"].as_str(), Some("head" | "worker" | "reader")),
                "compositions/{}: non-role step preset {}",
                composition.name,
                item["preset"]
            );
        }
    }
}

#[test]
fn fetch_plan_no_broca_vector_has_compaction() {
    let mut checked = 0;
    for (what, plan) in every_vector_plan() {
        // Only named production plan and first-send vectors exercise Broca's
        // runner capabilities. Admission fixtures are synthetic runners even
        // when their provider parameters mention Broca.
        let broca_production = what.contains("/plans/broca-") || what.contains("/sends/broca-");
        if broca_production {
            assert!(
                plan.get("compaction_item").is_none(),
                "{what}: Broca refuses plan.compaction_item"
            );
            assert!(
                plan["composition"].get("compaction").is_none(),
                "{what}: Broca cannot compact"
            );
            checked += 1;
        }
    }
    assert!(checked >= 8, "only {checked} Broca plan copies checked");
}

#[test]
fn fetch_plan_composition_compaction_matches_the_plan_item() {
    for (what, plan) in every_vector_plan() {
        match plan.get("compaction_item") {
            Some(item) => assert_eq!(
                plan["composition"].get("compaction"),
                Some(&json!({"provider": item["provider"]})),
                "{what}"
            ),
            None => assert!(
                plan["composition"].get("compaction").is_none(),
                "{what}: omit compaction entirely, never null"
            ),
        }
    }
}

#[test]
fn fetch_plan_magic_context_step_transforms_require_magic_context_compaction_in_every_vector() {
    let mut checked = 0;
    for (what, plan) in every_vector_plan() {
        let has_magic_context_step = plan["step_transform_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["provider"] == "magic-context");
        if has_magic_context_step {
            assert_eq!(
                plan["compaction_item"]["provider"], "magic-context",
                "{what}: Magic Context hooks require Magic Context compaction"
            );
            checked += 1;
        }
    }
    for composition in compositions() {
        let has_magic_context_step = composition.pretty["step_transform_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["provider"] == "magic-context");
        if has_magic_context_step {
            assert_eq!(
                composition.pretty["compaction"]["provider"], "magic-context",
                "compositions/{}: Magic Context hooks require Magic Context compaction",
                composition.name
            );
            checked += 1;
        }
    }
    assert!(
        checked >= 4,
        "only {checked} Magic Context hook vectors checked"
    );
}

#[test]
fn fetch_plan_worker_and_reader_plans_without_compaction_have_no_magic_context_items() {
    for name in [
        "broca-worker",
        "broca-worker-unknown-provider",
        "broca-reader",
    ] {
        let plan = plan_named(name).pretty;
        assert!(
            plan.get("compaction_item").is_none(),
            "{name}: fixture must not compact"
        );
        for list in ["tool_items", "system_text_items"] {
            assert!(
                plan[list]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|item| item["provider"] != "magic-context"),
                "{name}: {list} must not carry a Magic Context item"
            );
        }
    }
}

#[test]
fn removing_a_tool_changes_the_composition_digest() {
    let head = plan_named("broca-head");
    let mut composition = head.pretty["composition"].clone();
    let aft_tools = composition["providers"][0]["tools"].as_array_mut().unwrap();
    assert_eq!(aft_tools[0]["name"], "bash");
    aft_tools.remove(0);
    let changed = sha256_hex_utf8(&canonical(&composition, "changed composition"));
    assert_ne!(Value::String(changed), head.pretty["composition_digest"]);
}

#[test]
fn send_bodies_embed_plan_vectors_byte_for_byte() {
    let plan_bytes: BTreeMap<Vec<u8>, String> = plans()
        .into_iter()
        .map(|plan| (plan.jcs, plan.name))
        .collect();
    let sends = files_with_extension("sends", "json");
    assert!(sends.len() >= 2, "expected at least 2 send bodies");
    for path in sends {
        let body = read_json(&path);
        let what = path.display().to_string();
        for field in ["prompt", "send_id"] {
            assert!(body[field].is_string(), "{what}: {field}");
        }
        assert!(
            body.get("tools").is_none() && body.get("system").is_none(),
            "{what}: a plan send carries neither tools nor system"
        );
        let bytes = canonical(&body["plan"], &what).into_bytes();
        assert!(
            plan_bytes.contains_key(&bytes),
            "{what}: embedded plan matches no plans/ vector"
        );
    }
}

/// Every `call_key` string anywhere under `value`, with its JSON path.
fn call_keys(value: &Value, path: &str, out: &mut Vec<(String, String)>) {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let child_path = format!("{path}.{key}");
                if key == "call_key" {
                    if let Some(text) = child.as_str() {
                        out.push((child_path.clone(), text.to_string()));
                    }
                }
                call_keys(child, &child_path, out);
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter().enumerate() {
                call_keys(child, &format!("{path}[{index}]"), out);
            }
        }
        _ => {}
    }
}

fn check_pf_key(key: &str, what: &str) {
    validate_call_key(key).unwrap_or_else(|error| panic!("{what}: {key:?}: {error}"));
    let record_id = key.strip_prefix("pf:").expect("pf: prefix");
    assert!(
        !record_id.is_empty() && record_id.len() <= RECORD_ID_MAX_LEN,
        "{what}: relay record id must be 1 to {RECORD_ID_MAX_LEN} bytes"
    );
}

#[test]
fn every_pf_call_key_passes_the_subc_validator() {
    let mut found = Vec::new();
    for folder in ["calls", "sends", "admission"] {
        for path in files_with_extension(folder, "json") {
            if path.file_name().and_then(|name| name.to_str()) == Some("pf-call-keys.json") {
                continue;
            }
            call_keys(&read_json(&path), &path.display().to_string(), &mut found);
        }
    }
    let pf: Vec<_> = found
        .iter()
        .filter(|(_, key)| key.starts_with("pf:"))
        .collect();
    assert!(
        pf.len() >= 3,
        "expected at least 3 pf: keys in the call vectors"
    );
    for (what, key) in pf {
        check_pf_key(key, what);
    }
    // Every other call key in the vectors (the originating carriers' keys)
    // must be well formed too.
    for (what, key) in &found {
        validate_call_key(key).unwrap_or_else(|error| panic!("{what}: {key:?}: {error}"));
    }

    let table = read_json(&vectors_dir().join("calls/pf-call-keys.json"));
    let valid = table["valid"].as_array().unwrap();
    assert!(
        valid
            .iter()
            .any(|case| case["call_key"].as_str().unwrap().len() == 256),
        "the table includes a key at the 256-byte bound"
    );
    for case in valid {
        check_pf_key(
            case["call_key"].as_str().unwrap(),
            case["name"].as_str().unwrap(),
        );
    }
    for case in table["invalid"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let key = case["call_key"].as_str().unwrap();
        let by_validator = validate_call_key(key).is_err();
        match case["refused_by"].as_str().unwrap() {
            "validate_call_key" => {
                assert!(by_validator, "{name}: the validator must refuse {key:?}")
            }
            "record_id_rule" => {
                assert!(
                    !by_validator,
                    "{name}: only the record id rule refuses this key"
                );
                assert!(key.strip_prefix("pf:").unwrap().is_empty(), "{name}");
            }
            other => panic!("{name}: unknown refused_by {other}"),
        }
    }
}

#[test]
fn relayed_calls_carry_origin_beside_call_key_and_decode_as_tool_calls() {
    let mut with_origin = 0;
    for path in files_with_extension("calls", "json") {
        if path.file_name().and_then(|name| name.to_str()) == Some("pf-call-keys.json") {
            continue;
        }
        let what = path.display().to_string();
        let body = read_json(&path);
        // subc-protocol's `ToolCallRequest` ignores members it does not
        // know, so a provider on today's type still accepts a call carrying
        // the extra top-level `origin` member.
        let decoded: ToolCallRequest =
            serde_json::from_value(body.clone()).unwrap_or_else(|error| panic!("{what}: {error}"));
        assert!(
            decoded
                .call_key
                .as_deref()
                .is_some_and(|key| key.starts_with("pf:")),
            "{what}"
        );
        assert!(
            body["arguments"].get("origin").is_none()
                && body["arguments"].get("call_key").is_none(),
            "{what}: correlation never travels inside arguments"
        );
        if body["name"] == "web_search" {
            assert_eq!(
                path.file_name().unwrap(),
                "relayed-web-search-from-opencode-plugin.json"
            );
            assert!(
                body.get("origin").is_none(),
                "{what}: plugin calls have no originating key"
            );
            assert_eq!(
                body["arguments"]
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect::<BTreeSet<_>>(),
                [
                    "query",
                    "max_results",
                    "include_domains",
                    "recency",
                    "agent_assertion"
                ]
                .into_iter()
                .collect(),
                "{what}"
            );
            assert!(body["arguments"]["query"].is_string());
            assert!(body["arguments"]["agent_assertion"]["claims"].is_object());
        }
        let allowed: BTreeSet<&str> = ["name", "arguments", "call_key", "origin"]
            .into_iter()
            .collect();
        for key in body.as_object().unwrap().keys() {
            assert!(
                allowed.contains(key.as_str()),
                "{what}: unexpected top-level {key}"
            );
        }
        if let Some(origin) = body.get("origin") {
            with_origin += 1;
            let object = origin.as_object().expect("origin object");
            assert_eq!(
                object.keys().map(String::as_str).collect::<BTreeSet<_>>(),
                ["call_key", "carrier"].into_iter().collect(),
                "{what}: origin is exactly {{carrier, call_key}}"
            );
            let carrier = origin["carrier"]
                .as_object()
                .expect("typed Principal object");
            assert_eq!(
                carrier.keys().map(String::as_str).collect::<BTreeSet<_>>(),
                ["kind", "module_id"].into_iter().collect(),
                "{what}"
            );
            assert_eq!(carrier["kind"], "reserved", "{what}");
            assert!(
                carrier["module_id"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty()),
                "{what}"
            );
            let principal: subc_protocol::Principal =
                serde_json::from_value(origin["carrier"].clone()).unwrap();
            assert_eq!(
                serde_json::to_value(principal).unwrap(),
                origin["carrier"],
                "{what}"
            );
        }
    }
    assert!(
        with_origin >= 2,
        "expected at least 2 relayed calls with an origin block"
    );
}

#[test]
fn admission_outcomes_are_what_they_claim() {
    let files = files_with_extension("admission", "json");
    assert!(files.len() >= 22, "expected at least 22 admission outcomes");
    let compositions: BTreeMap<String, Triple> = compositions()
        .into_iter()
        .map(|triple| (format!("compositions/{}.json", triple.name), triple))
        .collect();
    for path in files {
        let what = path.display().to_string();
        let outcome = read_json(&path);
        assert!(
            outcome["runner_declaration"]["hooks"].is_boolean(),
            "{what}: the runner's hook declaration is an explicit input"
        );
        assert!(
            outcome["runner_declaration"]["compaction"].is_boolean(),
            "{what}: the runner's compaction declaration is an explicit input"
        );
        for reference in ["plan", "composition", "first_send", "later_plan"] {
            if let Some(relative) = outcome.get(reference).and_then(Value::as_str) {
                assert!(
                    vectors_dir().join(relative).is_file(),
                    "{what}: {reference} {relative} missing"
                );
            }
        }
        let expected = &outcome["expected"];
        assert!(
            expected["admitted"].is_boolean(),
            "{what}: expected.admitted"
        );
        if expected["admitted"] == false {
            assert!(
                expected["code"].is_string(),
                "{what}: a refusal names its code"
            );
            assert_eq!(
                expected["writes"], "nothing",
                "{what}: refusals write nothing"
            );
        }
        let name = path.file_stem().and_then(|stem| stem.to_str()).unwrap();
        if let Some(relative) = outcome["later_plan"].as_str() {
            let later = read_json(&vectors_dir().join(relative));
            let sent = sha256_hex_utf8(&canonical(&later, &what));
            let first = outcome["first_send"]
                .as_str()
                .map(|relative| read_json(&vectors_dir().join(relative)))
                .unwrap_or_else(|| outcome["first_send_inline"].clone());
            match name {
                "admit-later-send-with-identical-plan" => {
                    assert_eq!(first["plan"], later, "{what}");
                    assert_eq!(expected, &json!({"admitted": true, "no_op": true}));
                }
                "refuse-later-send-with-different-plan" => {
                    let frozen = sha256_hex_utf8(&canonical(&first["plan"], &what));
                    assert_ne!(frozen, sent, "{what}");
                    assert_eq!(expected["code"], "plan_drift");
                    assert_eq!(expected["detail"], json!({"frozen": frozen, "sent": sent}));
                }
                "refuse-later-plan-after-planless-first-episode" => {
                    assert!(first.get("plan").is_none(), "{what}");
                    assert_eq!(expected["code"], "plan_drift");
                    assert_eq!(expected["detail"], json!({"sent": sent}));
                }
                _ => panic!("unchecked later plan: {what}"),
            }
        }
        let plan = match (outcome.get("plan"), outcome.get("plan_inline")) {
            (Some(relative), None) => read_json(&vectors_dir().join(relative.as_str().unwrap())),
            (None, Some(inline)) => inline.clone(),
            _ => continue,
        };
        let has_steps = !plan["step_transform_items"].as_array().unwrap().is_empty();
        if has_steps {
            assert_eq!(
                outcome["runner_declaration"]["compaction"], true,
                "{what}: step-transform fixtures declare compaction"
            );
            assert_eq!(
                outcome["runner_declaration"]["hooks"],
                !name.starts_with("refuse-runner-without-hooks-"),
                "{what}: the runner's hook declaration is an input to admission"
            );
        }
        let composition = compositions
            .get(
                outcome["composition"]
                    .as_str()
                    .expect("composition reference"),
            )
            .expect("composition file");
        let recomputed = sha256_hex_utf8(&canonical(&plan["composition"], &what));
        if name == "refuse-non-canonical-composition" {
            let providers = plan["composition"]["providers"].as_array().unwrap();
            assert!(
                providers
                    .windows(2)
                    .any(|pair| pair[0]["provider"].as_str().unwrap().as_bytes()
                        > pair[1]["provider"].as_str().unwrap().as_bytes()),
                "{what}: providers really are out of order"
            );
            assert_eq!(
                plan["composition_digest"], recomputed,
                "{what}: order is the only defect"
            );
            let mut normalized = plan["composition"].clone();
            normalized["providers"]
                .as_array_mut()
                .unwrap()
                .sort_by(|a, b| a["provider"].as_str().cmp(&b["provider"].as_str()));
            assert_eq!(normalized, composition.pretty, "{what}");
            assert_eq!(expected["code"], "invalid_params");
            assert_eq!(expected["detail"], json!({"field": "plan.composition"}));
            continue;
        }
        assert_eq!(
            recomputed, composition.digest,
            "{what}: plan composition is the referenced file"
        );
        match name {
            "admit-pre-tool-declared"
            | "admit-pre-tool-tightened"
            | "admit-pre-tool-two-phase"
            | "admit-text-only-and-hook-only" => {
                assert_eq!(expected["admitted"], true, "{what}");
                assert_eq!(
                    outcome["runner_declaration"],
                    json!({"hooks": true, "compaction": true}),
                    "{what}: admitted hook plans require both declarations"
                );
                assert_eq!(
                    plan["compaction_item"]["provider"], "magic-context",
                    "{what}"
                );
            }
            _ if name.starts_with("refuse-runner-without-hooks-") => {
                assert_eq!(
                    outcome["runner_declaration"],
                    json!({"hooks": false, "compaction": true}),
                    "{what}: runner declares compaction but not hooks"
                );
                assert_eq!(
                    expected,
                    &json!({
                        "admitted": false,
                        "code": "invalid_params",
                        "writes": "nothing",
                        "detail": {"field": "plan.step_transform_items"}
                    })
                );
                assert!(!plan["step_transform_items"].as_array().unwrap().is_empty());
                assert_eq!(
                    plan["compaction_item"]["provider"], "magic-context",
                    "{what}"
                );
            }
            "refuse-pre-tool-append" => {
                let subscription = &plan["step_transform_items"][0]["subscriptions"][0];
                assert_eq!(subscription["hook"], "pre_tool");
                assert_eq!(subscription["ops"], json!(["append"]));
                assert_eq!(
                    expected,
                    &json!({"admitted": false, "code": "invalid_params", "writes": "nothing", "detail": {
                        "field": "plan.step_transform_items", "item": 0, "subscription": 0, "problem": "ops_on_pre_tool"
                    }})
                );
            }
            "refuse-duplicate-provider" => {
                let items = plan["tool_items"].as_array().unwrap();
                let providers: BTreeSet<_> = items
                    .iter()
                    .map(|item| item["provider"].as_str().unwrap())
                    .collect();
                assert!(
                    providers.len() < items.len(),
                    "{what}: duplicate really repeats"
                );
                assert_eq!(expected["code"], "invalid_params");
                assert_eq!(expected["detail"], json!({"field": "plan.tool_items"}));
            }
            "refuse-optional-non-text" | "refuse-optional-false" | "refuse-optional-false-tool" => {
                let field = if name == "refuse-optional-non-text" {
                    assert_eq!(plan["compaction_item"]["optional"], true, "{what}");
                    "plan.compaction_item.optional"
                } else if name == "refuse-optional-false-tool" {
                    assert_eq!(plan["tool_items"][0]["optional"], false, "{what}");
                    "plan.tool_items[0].optional"
                } else {
                    assert_eq!(plan["system_text_items"][1]["optional"], false, "{what}");
                    "plan.system_text_items[1].optional"
                };
                assert_eq!(expected["code"], "invalid_params");
                assert_eq!(expected["detail"], json!({"field": field}));
            }
            "refuse-tools-beside-plan"
            | "refuse-system-beside-plan"
            | "refuse-context_management-beside-plan" => {
                let field = expected["detail"]["field"].as_str().unwrap();
                assert_eq!(name, format!("refuse-{field}-beside-plan"));
                assert!(outcome["send_inline"].get(field).is_some(), "{what}");
                assert_eq!(outcome["send_inline"]["plan"], plan, "{what}");
                assert_eq!(expected["code"], "invalid_params");
            }
            "refuse-required-unknown-provider"
            | "refuse-required-timeout"
            | "refuse-required-refused"
            | "admit-optional-text-unknown-provider"
            | "admit-optional-text-timeout"
            | "admit-optional-text-refused" => {
                let fetch = &outcome["fetches"][0];
                let reason = fetch.get("reason").unwrap_or(&fetch["route_open"]);
                assert_eq!(
                    name.rsplit_once('-').unwrap().1,
                    if reason == "unknown_module" {
                        "provider"
                    } else {
                        reason.as_str().unwrap()
                    }
                );
                let optional = name.starts_with("admit");
                let role = if optional {
                    "system_text_items"
                } else {
                    "tool_items"
                };
                let item = plan[role]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|item| item["provider"] == fetch["provider"])
                    .unwrap();
                assert_eq!(
                    item.get("optional")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    optional
                );
                let mut detail = json!({"provider": fetch["provider"], "reason": reason});
                if reason == "refused" {
                    detail["provider_code"] = fetch["provider_code"].clone();
                    assert!(detail["provider_code"].is_string());
                } else {
                    assert!(fetch.get("provider_code").is_none());
                }
                if optional {
                    detail["kind"] = json!("system_text");
                    assert_eq!(expected["absent_items"], json!([detail]));
                } else {
                    assert_eq!(expected["code"], "fetch_unavailable");
                    assert_eq!(expected["class"], "transient");
                    assert_eq!(expected["detail"], detail);
                }
            }
            _ if name.starts_with("admit-optional-tool-") => {
                assert_eq!(expected["admitted"], true);
                assert_eq!(
                    outcome["runner_declaration"]["capabilities"],
                    json!(["fetch-plan-optional-tools/v1"])
                );
                let absent = expected["baseline"]["absent_items"].as_array().unwrap();
                assert_eq!(absent[0]["provider"], "plexus");
                assert_eq!(absent[0]["kind"], "tool");
                let tool = plan["tool_items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|t| t["provider"] == "plexus")
                    .unwrap();
                assert_eq!(tool["optional"], true);
                assert_eq!(outcome["fetches"][0]["phase"], "tools");
                assert_eq!(outcome["fetches"][0]["budget_ms"], 5000);
                let mut admitted = plan["composition"].clone();
                admitted["providers"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|p| p["provider"] != "plexus");
                assert_eq!(
                    read_json(
                        &vectors_dir().join(outcome["admitted_composition"].as_str().unwrap())
                    ),
                    admitted
                );
                assert_eq!(
                    expected["baseline"]["composition_digest"],
                    sha256_hex(canonical(&admitted, &what).as_bytes())
                );
                for item in absent {
                    assert!(matches!(
                        item["reason"].as_str().unwrap(),
                        "timeout" | "unknown_module" | "refused" | "plan_stale"
                    ));
                    assert_eq!(
                        item.get("provider_code").is_some(),
                        item["reason"] == "refused"
                    );
                }
                if name == "admit-optional-tool-plan-stale" {
                    assert_eq!(absent[0]["reason"], "plan_stale");
                    assert_eq!(outcome["fetches"][0]["answer"]["tool_names"], json!([]));
                    assert_eq!(
                        outcome["fetches"][0]["differences"],
                        json!([{"kind": "tools", "provider": "plexus", "missing": ["web_search"], "unexpected": []}])
                    );
                }
                if name == "admit-optional-tool-with-text-item"
                    || name == "admit-optional-tool-two-phase"
                    || name == "admit-optional-tool-two-phase-broca"
                {
                    assert_eq!(absent.len(), 2);
                    assert_eq!(absent[1]["kind"], "system_text");
                    assert_eq!(absent[1]["provider"], "plexus");
                } else {
                    assert_eq!(absent.len(), 1);
                }
                if name == "admit-optional-tool-two-phase"
                    || name == "admit-optional-tool-two-phase-broca"
                {
                    let text = &outcome["fetches"][1];
                    assert_eq!(text["phase"], "text");
                    assert_eq!(text["request"]["composition"], admitted);
                    let request_file = text["request_file"].as_str().unwrap();
                    assert_eq!(
                        read_json(&vectors_dir().join(request_file)),
                        text["request"],
                        "{what}: pinned second-round text request"
                    );
                    assert_eq!(
                        text["answer"]["system_text"]["composition_digest"],
                        expected["baseline"]["composition_digest"]
                    );
                    if name == "admit-optional-tool-two-phase-broca" {
                        assert_eq!(
                            request_file,
                            "catalog-requests/optional-tool-two-phase-broca-text.json"
                        );
                    }
                }
            }
            "refuse-tool-name-collision" => {
                let detail = &expected["detail"];
                let providers: Vec<_> = plan["composition"]["providers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|entry| {
                        entry["tools"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|tool| tool["name"] == detail["name"])
                    })
                    .map(|entry| entry["provider"].clone())
                    .collect();
                assert!(providers.len() > 1, "{what}");
                assert_eq!(detail["providers"], json!(providers));
                assert_eq!(expected["code"], "tool_name_collision");
            }
            "refuse-fetched-capabilities-differ-from-composition"
            | "refuse-fetched-text_tool_names-differ-from-composition" => {
                let reply = &outcome["fetches"][0];
                let entry = plan["composition"]["providers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|entry| entry["provider"] == reply["provider"])
                    .unwrap();
                let detail = if name == "refuse-fetched-capabilities-differ-from-composition" {
                    let tool = &reply["answer"]["tools"][0];
                    let composed = entry["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|t| t["name"] == tool["name"])
                        .unwrap();
                    assert_ne!(composed["capabilities"], tool["capabilities"], "{what}");
                    json!({"provider": reply["provider"], "kind": "capabilities", "tool": tool["name"], "expected": composed["capabilities"], "got": tool["capabilities"]})
                } else {
                    let composed: BTreeSet<_> = entry["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|t| t["name"].as_str().unwrap())
                        .collect();
                    let fetched: BTreeSet<_> = reply["answer"]["system_text"]["tool_names"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|t| t.as_str().unwrap())
                        .collect();
                    assert_ne!(composed, fetched, "{what}");
                    json!({"provider": reply["provider"], "kind": "text_tool_names", "missing": composed.difference(&fetched).collect::<Vec<_>>(), "unexpected": fetched.difference(&composed).collect::<Vec<_>>()})
                };
                assert_eq!(expected["code"], "plan_stale");
                assert_eq!(expected["detail"], json!({"differences": [detail]}));
            }
            "refuse-plan-composition-digest-mismatch" => {
                assert_ne!(
                    plan["composition_digest"],
                    Value::String(recomputed),
                    "{what}"
                );
                assert_eq!(expected["code"], "invalid_params");
                assert_eq!(
                    expected["detail"],
                    json!({"field": "plan.composition_digest"})
                );
            }
            "refuse-fetch-composition-digest-mismatch" => {
                let reply = &outcome["fetches"][0]["answer"];
                assert_ne!(
                    reply["composition_digest"], plan["composition_digest"],
                    "{what}"
                );
                assert_eq!(expected["code"], "plan_stale");
                assert_eq!(
                    expected["detail"],
                    json!({"differences": [{"provider": outcome["fetches"][0]["provider"], "kind": "composition_digest", "expected": plan["composition_digest"], "got": reply["composition_digest"]}]})
                );
            }
            "refuse-fetched-tools-differ-from-composition" => {
                let fetched = strings(&outcome["fetches"][0]["answer"]["tool_names"]);
                let entry = plan["composition"]["providers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|entry| entry["provider"] == outcome["fetches"][0]["provider"])
                    .unwrap();
                let composed: Vec<String> = entry["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|tool| tool["name"].as_str().unwrap().to_string())
                    .collect();
                assert_ne!(fetched, composed, "{what}");
                let fetched: BTreeSet<_> = fetched.into_iter().collect();
                let composed: BTreeSet<_> = composed.into_iter().collect();
                assert_eq!(expected["code"], "plan_stale");
                assert_eq!(
                    expected["detail"],
                    json!({"differences": [{"provider": outcome["fetches"][0]["provider"], "kind": "tools", "missing": composed.difference(&fetched).collect::<Vec<_>>(), "unexpected": fetched.difference(&composed).collect::<Vec<_>>()}]})
                );
            }
            _ => {}
        }
    }
}

/// A byte-for-byte copy of the tool-provider contract's composition-digest
/// vectors from the CortexKit `commons` repository (the sibling checkout
/// `../commons`, which owns the `tool-provider/v1` role crates): `master` at
/// commit
/// 25e29afe80dea2ec159473f545246707b82746b5, file
/// `test-vectors/tool-provider-v1/composition-digest.json` (crate
/// `cortexkit-role-tool-provider` 0.1.1, `catalog::composition_digest`).
/// Copied rather than depended on, and pinned so a silent edit of the copy
/// fails. To refresh it, copy the file again from commons and update the
/// path above, the commit and this digest together.
const COMMONS_COMPOSITION_DIGEST_FILE: &str = "commons/tool-provider-v1-composition-digest.json";
const COMMONS_COMPOSITION_DIGEST_SHA256: &str =
    "714af3c3a1504231e86cd5a4fe9c066214ef65d2d43a3aa8894df6555977ac1e";

#[test]
fn commons_composition_digest_copy_is_the_pinned_file() {
    let bytes = fs::read(vectors_dir().join(COMMONS_COMPOSITION_DIGEST_FILE))
        .expect("commons composition-digest copy");
    assert_eq!(sha256_hex(&bytes), COMMONS_COMPOSITION_DIGEST_SHA256);
}

#[test]
fn every_commons_composition_digest_case_matches_this_canonicaliser() {
    let file = read_json(&vectors_dir().join(COMMONS_COMPOSITION_DIGEST_FILE));
    let cases = file["digests"].as_array().expect("digests array");
    assert!(cases.len() >= 4, "expected at least 4 digest cases");
    let mut refused_by_shared = 0;
    for case in cases {
        let name = case["name"].as_str().expect("case name");
        let mut text = String::new();
        jcs(&case["composition"], &mut text);
        assert_eq!(
            text,
            case["jcs"].as_str().expect("jcs"),
            "{name}: JCS bytes"
        );
        assert_eq!(
            sha256_hex_utf8(&text),
            case["composition_digest"].as_str().expect("digest"),
            "{name}: digest"
        );
        // The shared implementation must agree or refuse; it may never
        // produce different bytes.
        match canonical_json(&case["composition"]) {
            Ok(shared) => assert_eq!(shared, text, "{name}: prefrontal_core::rfc8785"),
            Err(_) => refused_by_shared += 1,
        }
    }
    assert!(
        refused_by_shared >= 1,
        "the exponent-form case is outside prefrontal_core::rfc8785's domain"
    );
    for case in file["same_digest"].as_array().expect("same_digest array") {
        let name = case["name"].as_str().expect("case name");
        assert_eq!(
            canonical(&case["a"], name),
            canonical(&case["b"], name),
            "{name}"
        );
    }
}

#[test]
fn numbers_take_the_ecmascript_form() {
    // Examples from RFC 8785 appendix B plus the commons cases.
    for (value, expected) in [
        (0.0, "0"),
        (-0.0, "0"),
        (1.0, "1"),
        (-1.5, "-1.5"),
        (0.5, "0.5"),
        (1e30, "1e+30"),
        (1e-7, "1e-7"),
        (1.5e-7, "1.5e-7"),
        (0.000001, "0.000001"),
        (1e21, "1e+21"),
        (1e20, "100000000000000000000"),
        (333333333.3333333, "333333333.3333333"),
        (5e-324, "5e-324"),
        (1.7976931348623157e308, "1.7976931348623157e+308"),
        (9007199254740992.0, "9007199254740992"),
    ] {
        assert_eq!(es_number(value), expected, "{value:e}");
    }
}

#[test]
fn subscription_vocabulary_is_complete_and_stage_two_uses_no_approve_gate() {
    let vocabulary = read_json(&vectors_dir().join("subscriptions.json"));
    assert_eq!(
        vocabulary["hooks"],
        json!(["pre_user", "post_assistant", "pre_tool", "post_tool"])
    );
    assert_eq!(
        vocabulary["phases"],
        json!(["mutate", "validate", "approve"])
    );
    assert_eq!(vocabulary["approve_decline_reason"], "pre_tool_declined");
    let subscriptions = vocabulary["subscriptions"].as_array().unwrap();
    assert_eq!(subscriptions.len(), 3);
    for (subscription, phase) in subscriptions.iter().zip(strings(&vocabulary["phases"])) {
        assert_eq!(subscription["hook"], "pre_tool");
        assert_eq!(subscription["phase"], phase);
        assert_eq!(subscription["ops"], json!([]));
        assert_eq!(subscription["on_unavailable"], "refuse");
        assert_eq!(subscription["budget_ms"], 1000);
    }
    for triple in triples("plans") {
        for item in triple.pretty["step_transform_items"].as_array().unwrap() {
            for subscription in item["subscriptions"].as_array().unwrap() {
                assert!(strings(&vocabulary["hooks"])
                    .contains(&subscription["hook"].as_str().unwrap().to_string()));
                if let Some(phase) = subscription.get("phase") {
                    assert_eq!(subscription["hook"], "pre_tool");
                    assert!(strings(&vocabulary["phases"])
                        .contains(&phase.as_str().unwrap().to_string()));
                    assert_ne!(phase, "approve");
                }
            }
        }
    }
}

#[test]
fn catalog_requests_preserve_tool_preset_and_params_and_text_only_shape() {
    let requests = read_json(&vectors_dir().join("catalog-requests.json"));
    for (case, plan_name, role) in [
        ("tool-and-text", "broca-head", "tool_items"),
        ("worker-tool-and-text", "broca-worker", "tool_items"),
        ("text-only", "text-only-and-hook-only", "system_text_items"),
    ] {
        let plan = read_json(&vectors_dir().join(format!("plans/{plan_name}.json")));
        let provider = &requests[case]["provider"];
        let request = &requests[case]["request"];
        let item = plan[role]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| &item["provider"] == provider)
            .unwrap();
        assert_eq!(request["composition"], plan["composition"]);
        if role == "tool_items" {
            assert_eq!(request["preset"], item["preset"]);
            assert_eq!(request["params"], item["params"]);
        } else {
            assert_eq!(request["params"], json!({}));
            assert!(request.get("preset").is_none());
            assert!(!plan["tool_items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| &item["provider"] == provider));
        }
        let text = plan["system_text_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| &item["provider"] == provider)
            .unwrap();
        assert_eq!(
            request["system_text"],
            json!({"preset": text["preset"], "params": text["params"]})
        );
    }
}

/// Recompute whether the plan is admitted from the provider's transform.declare
/// reply. A frozen refuse policy may tighten a declared pass policy, and the
/// frozen budget may be smaller than the declared budget, but not larger.
#[test]
fn subscription_admission_compares_declaration_bounds() {
    let mut checked = BTreeSet::new();
    for path in files_with_extension("admission", "json") {
        let outcome = read_json(&path);
        let Some(declarations) = outcome["declarations"].as_array() else {
            continue;
        };
        let name = path.file_stem().unwrap().to_str().unwrap().to_string();
        checked.insert(name.clone());
        let plan = read_json(&vectors_dir().join(outcome["plan"].as_str().unwrap()));
        let mut differences = Vec::new();
        for item in plan["step_transform_items"].as_array().unwrap() {
            let declaration = declarations.iter().find(|d| {
                d["provider"] == item["provider"]
                    && d.get("preset") == item.get("preset")
                    && d["params"] == item["params"]
            });
            let Some(declaration) = declaration else {
                let mut difference =
                    json!({"kind": "preset_missing", "provider": item["provider"]});
                if let Some(preset) = item.get("preset") {
                    difference["preset"] = preset.clone();
                }
                differences.push(difference);
                continue;
            };
            for subscription in item["subscriptions"].as_array().unwrap() {
                let bound = declaration["answer"]["subscriptions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|d| {
                        d["hook"] == subscription["hook"]
                            && d.get("phase") == subscription.get("phase")
                    });
                let Some(bound) = bound else {
                    differences.push(json!({"kind": "subscription_missing", "provider": item["provider"], "hook": subscription["hook"], "phase": subscription["phase"]}));
                    continue;
                };
                let declared_policy = bound["on_unavailable"].as_str().unwrap_or(
                    if bound["hook"] == "post_assistant" {
                        "pass"
                    } else {
                        "refuse"
                    },
                );
                for field in ["on_unavailable", "budget_ms", "tools", "ops"] {
                    let loosened = match field {
                        "on_unavailable" => {
                            declared_policy == "refuse" && subscription[field] == "pass"
                        }
                        "budget_ms" => {
                            subscription[field].as_u64().unwrap() > bound[field].as_u64().unwrap()
                        }
                        "tools" => bound.get(field).is_some_and(|declared| {
                            subscription.get(field).is_none_or(|planned| {
                                strings(planned)
                                    .iter()
                                    .any(|tool| !strings(declared).contains(tool))
                            })
                        }),
                        "ops" => strings(&subscription[field])
                            .iter()
                            .any(|op| !strings(&bound[field]).contains(op)),
                        _ => unreachable!(),
                    };
                    if loosened {
                        differences.push(json!({"kind": "subscription_loosened", "provider": item["provider"], "hook": subscription["hook"], "phase": subscription["phase"], "field": field}));
                    }
                }
            }
        }
        let computed = if differences.is_empty() {
            json!({"admitted": true, "frozen_step_transform_items": plan["step_transform_items"]})
        } else {
            json!({"admitted": false, "code": "plan_stale", "detail": {"differences": differences}, "writes": "nothing"})
        };
        assert_eq!(outcome["expected"], computed, "{name}");
    }
    assert_eq!(
        checked,
        [
            "admit-pre-tool-declared",
            "admit-pre-tool-tightened",
            "admit-pre-tool-two-phase",
            "admit-text-only-and-hook-only",
            "admit-presetless-items",
            "refuse-subscription-loosened-on_unavailable",
            "refuse-subscription-loosened-budget_ms",
            "refuse-declared-hook-gone",
            "refuse-declared-preset-gone",
            "refuse-declared-preset-gone-two-subscriptions",
            "refuse-subscription-loosened-tools",
            "refuse-subscription-loosened-ops",
            "refuse-subscription-loosened-validate-phase",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    );
}
