//! The samples in `test-vectors/module-hooks-permission-v1`, from the code that
//! files the cards, serves the Permissions page and builds plans.

use std::path::{Path, PathBuf};
use std::pin::Pin;

use sha2::{Digest, Sha256};

use super::*;
use crate::fetch_plan::plan::{
    build_plan, ComposedTool, PlanItem, PlanSpec, RunnerCapabilities, SessionKind, StepHooks,
    ToolItem,
};
use crate::fetch_plan::preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter};

const COUNTER: &str = "word-counter";
const UPDATE: &str = "UPDATE_MODULE_HOOKS_PERMISSION_VECTORS";
const OUTPUT: &str = "MODULE_HOOKS_PERMISSION_VECTORS_OUTPUT_DIR";

/// It masks keys in messages and in what tools return.
fn masks_keys() -> Value {
    json!([
        {"hook":"pre_user","ops":["replace"],"on_unavailable":"refuse"},
        {"hook":"post_tool","ops":["replace","replace_structured"],"reads_structured":true,"on_unavailable":"refuse"},
    ])
}

fn masks_messages() -> Value {
    json!([{"hook":"pre_user","ops":["replace"],"on_unavailable":"refuse"}])
}

fn counts_words() -> Value {
    json!([{"hook":"post_assistant","ops":[],"on_unavailable":"pass"}])
}

fn listed(module: &str, hooks: Value) -> Value {
    let mut entry = guard(hooks);
    entry["module_id"] = json!(module);
    entry
}

struct Declares;

impl PreflightPort for Declares {
    fn catalog<'a>(&'a self, _: &'a str, _: &'a Path, _: Value) -> Reply<'a> {
        unreachable!("the tools are final already")
    }
    fn describe<'a>(&'a self, _: &'a str, _: &'a Path) -> Reply<'a> {
        unreachable!("the tools are final already")
    }
    fn transform_declare<'a>(&'a self, _: &'a str, _: &'a Path, _: &'a str) -> Reply<'a> {
        Box::pin(async {
            Ok(json!({"subscriptions":[
                {"hook":"pre_user","ops":["replace"],"on_unavailable":"refuse","budget_ms":500},
                {"hook":"post_tool","ops":["replace","replace_structured"],"reads_structured":true,
                 "on_unavailable":"refuse","budget_ms":500},
            ]}))
        })
    }
}

type Reply<'a> =
    Pin<Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

async fn plan(computer: &Computer, modules: &[Value]) -> Value {
    let catalog = RawCatalog {
        modules: modules.to_vec(),
        complete: Some(true),
    };
    let saved = computer.store.module_hook_permissions().unwrap();
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), Declares, "machine")
        .with_hook_policy(Arc::new(HookPolicy::new(saved, &catalog)));
    let mut spec = PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new("aft", "worker", json!({})),
            tools: ["read", "bash"]
                .map(|name| ComposedTool::new(name, &[]))
                .into(),
        }],
        runner_capabilities: RunnerCapabilities {
            step_hooks: StepHooks::ALL,
            declares_pre_user_replace: true,
            declares_hook_structured: true,
            ..Default::default()
        },
        ..Default::default()
    };
    crate::fetch_plan::production::add_allowed_modules(
        &preflighter,
        modules,
        Path::new("/project"),
        SessionKind::Worker,
        &mut spec,
        true,
        tokio::time::Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    build_plan(&spec).unwrap().value
}

/// Compare a file with the recorded one, or record it. Answers its checksum line.
fn check(name: &str, value: &Value) -> String {
    let bytes = format!("{}\n", serde_json::to_string_pretty(value).unwrap());
    check_bytes(name, &bytes);
    format!("{:x}  {name}\n", Sha256::digest(&bytes))
}

fn check_bytes(name: &str, bytes: &str) {
    let recorded =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/module-hooks-permission-v1");
    if std::env::var_os(UPDATE).is_some() {
        let output = std::env::var_os(OUTPUT).map_or(recorded, PathBuf::from);
        std::fs::create_dir_all(&output).unwrap();
        std::fs::write(output.join(name), bytes).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(recorded.join(name)).unwrap();
    assert_eq!(expected, bytes, "{name}");
}

#[tokio::test]
async fn module_hooks_permission_samples_match_the_code() {
    let computer = Computer::new("module-permissions-samples");
    let runtime = ManagerRuntime::new_for_tests(
        computer.store.clone(),
        computer._scratch.join("subc.json"),
        computer._scratch.join("store.db"),
        computer._scratch.path().to_path_buf(),
    );
    let approvals = Principal::Reserved {
        module_id: "cingulate".into(),
    };
    let mut sums = String::new();
    let mut record = |name: &str, value: &Value| sums.push_str(&check(name, value));
    let ask = |caller: Option<&Principal>, method: &str, params: Value| {
        let reply = match runtime.dispatch_permissions(caller, method, &params) {
            Ok(result) => json!({"result": result}),
            Err(error) => json!({"error": error}),
        };
        json!({"request": {"method": method, "params": params}, "reply": reply})
    };

    let guard_first = [listed(GUARD, masks_messages())];
    computer.pass(guard_first.to_vec()).await;
    computer.approvals.answer(card::ALLOW, true);
    let guard_more = [listed(GUARD, masks_keys())];
    computer.pass(guard_more.to_vec()).await;
    let filings = computer.approvals.filings();
    assert_eq!(filings.len(), 2);
    let filing = |params: &Value| json!({"method":"consent.request","params":params});
    record("filing-more.json", &filing(&filings[1]));

    let fresh = Computer::new("module-permissions-samples-first");
    fresh.pass(guard_more.to_vec()).await;
    record(
        "filing-masking.json",
        &filing(&fresh.approvals.filings()[0]),
    );
    fresh.offer_card_words();
    fresh.pass(guard_more.to_vec()).await;
    assert_eq!(
        fresh.approvals.filings().len(),
        1,
        "an unchanged open card must not ring again"
    );

    let translated = Computer::new("module-permissions-samples-words");
    translated.offer_card_words();
    translated.pass(guard_first.to_vec()).await;
    let first = &translated.approvals.filings()[0];
    assert_eq!(first["words"]["title"]["code"], "allow_module");
    record("filing-masking-words.json", &filing(first));
    translated.approvals.answer(card::ALLOW, true);
    let tools = ["bash", "edit", "fetch", "list", "read", "write"];
    let all = json!([
        {"hook":"pre_user","ops":[]},
        {"hook":"pre_user","ops":["append"]},
        {"hook":"pre_user","ops":["replace"]},
        {"hook":"pre_tool","phase":"validate","tools":tools},
        {"hook":"pre_tool","phase":"approve","tools":tools},
        {"hook":"pre_tool","phase":"mutate","tools":tools},
        {"hook":"pre_tool","phase":"mutate","tools":["bash","edit"]},
        {"hook":"post_tool","ops":["replace"],"tools":tools},
        {"hook":"post_tool","ops":["append"],"tools":tools},
        {"hook":"post_tool","ops":[],"tools":tools},
        {"hook":"post_assistant","ops":["append"]},
        {"hook":"post_assistant","ops":[]},
    ]);
    translated.pass(vec![listed(GUARD, all)]).await;
    let more = &translated.approvals.filings()[1];
    assert_eq!(more["words"]["title"]["code"], "allow_module_more");
    record("filing-more-words.json", &filing(more));

    let refuses = Computer::new("module-permissions-samples-words-refused");
    refuses.offer_card_words();
    *refuses.approvals.refuse_words.lock().unwrap() = true;
    refuses.pass(guard_more.to_vec()).await;
    let attempts = refuses.approvals.filings();
    assert_eq!(attempts.len(), 2);
    assert!(attempts[0].get("words").is_some());
    assert_eq!(attempts[1], fresh.approvals.filings()[0]);
    assert_eq!(refuses.approvals.open().len(), 1);

    computer.approvals.answer(card::ALLOW, true);
    let both = [listed(GUARD, masks_keys()), listed(COUNTER, counts_words())];
    computer.pass(both.to_vec()).await;
    computer.approvals.answer(card::DENY, false);
    computer.pass(both.to_vec()).await;
    let rows = ask(Some(&approvals), LIST, json!({}));
    assert_eq!(
        rows["reply"]["result"]["grants"].as_array().unwrap().len(),
        2
    );
    record("permissions-list.json", &rows);
    // An update of the allowed module has a list that can't be read.
    let broken = [
        listed(GUARD, json!({"malformed":"hooks[0].ops is missing"})),
        listed(COUNTER, counts_words()),
    ];
    computer.pass(broken.to_vec()).await;
    let params = json!({});
    let reply = list(&computer.store, &computer.state, &params).unwrap();
    let request = json!({"method": LIST, "params": params});
    record(
        "permissions-list-problem.json",
        &json!({"request": request, "reply": {"result": reply}}),
    );
    record("plan-with-user-grants.json", &plan(&computer, &both).await);

    let allowed = json!({"id":"module-hooks:allow:key-guard"});
    record(
        "permissions-revoke-refused.json",
        &ask(Some(&Principal::Direct), REVOKE, allowed.clone()),
    );
    record(
        "permissions-revoke-allowed.json",
        &ask(Some(&approvals), REVOKE, allowed.clone()),
    );
    record(
        "permissions-revoke-not-found.json",
        &ask(Some(&approvals), REVOKE, allowed),
    );
    record(
        "permissions-revoke-denied.json",
        &ask(
            Some(&approvals),
            REVOKE,
            json!({"id":"module-hooks:deny:word-counter"}),
        ),
    );
    check_bytes("SHA256SUMS", &sums);
}

/// One invented row for each phrase that a row of ours can have, for the apps and for
/// whoever translates them.
#[test]
fn permission_row_words_match_the_recorded_rows() {
    use crate::fetch_plan::required::UnservedReason as Reason;

    let answer = |hooks: &Value| HookAnswer {
        hooks: hooks.to_string(),
        at_ms: 1_798_365_600_000,
        card_id: Some("el_example".into()),
    };
    let many = ["bash", "edit", "fetch", "list", "read", "write"];
    let mut rows = Vec::new();
    for (module, hooks) in [
        ("key-guard", masks_keys()),
        (
            "notes-helper",
            json!([{"hook":"pre_user","ops":["append"]}]),
        ),
        ("diary", json!([{"hook":"pre_user","ops":[]}])),
        (
            "command-check",
            json!([
                {"hook":"pre_tool","phase":"validate","tools":["bash","edit"]},
                {"hook":"pre_tool","phase":"approve","tools":many},
            ]),
        ),
        (
            "path-fixer",
            json!([
                {"hook":"pre_tool","phase":"mutate","tools":["bash"]},
                {"hook":"post_tool","ops":["append"]},
            ]),
        ),
        ("log-reader", json!([{"hook":"post_tool","ops":[]}])),
        (
            "footnotes",
            json!([{"hook":"post_assistant","ops":["append"]}]),
        ),
        (COUNTER, counts_words()),
    ] {
        let list = HookList::read(&hooks).unwrap();
        rows.push(allowed_row(module, &answer(&hooks), &list, None));
    }
    let hooks = masks_messages();
    let list = HookList::read(&hooks).unwrap();
    let programs = [
        "Model Runner".to_owned(),
        "Third-Party Harnesses".to_owned(),
    ];
    for (reason, runners, holds_up) in [
        (Reason::AnswerUnusable, &programs[..0], true),
        (Reason::DeclarationRefused, &programs[..0], false),
        (Reason::NotAnswering, &programs[..0], true),
        (Reason::RunnerLacksGroup, &programs[..1], false),
        (Reason::HookNotRun, &programs[..], true),
        (Reason::RunnerHasNoHooks, &programs[1..], false),
    ] {
        let problem = problems::problem(reason, GUARD, runners, holds_up);
        rows.push(allowed_row(GUARD, &answer(&hooks), &list, Some(problem)));
    }
    rows.push(denied_row(COUNTER, &answer(&hooks), false));
    rows.push(denied_row(GUARD, &answer(&hooks), true));
    for row in &rows {
        assert!(row.get("words").is_some(), "{row}");
    }

    let recorded = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/prefrontal-permission-words-v1");
    let bytes = format!(
        "{}\n",
        serde_json::to_string_pretty(&json!({"grants": rows})).unwrap()
    );
    let sum = format!("{:x}  list.json\n", Sha256::digest(&bytes));
    if std::env::var_os("UPDATE_PERMISSION_WORDS_VECTORS").is_some() {
        std::fs::create_dir_all(&recorded).unwrap();
        std::fs::write(recorded.join("list.json"), &bytes).unwrap();
        std::fs::write(recorded.join("SHA256SUMS"), &sum).unwrap();
        return;
    }
    let read = |name: &str| std::fs::read_to_string(recorded.join(name)).unwrap();
    assert_eq!(read("list.json"), bytes);
    assert_eq!(read("SHA256SUMS"), sum);
}
