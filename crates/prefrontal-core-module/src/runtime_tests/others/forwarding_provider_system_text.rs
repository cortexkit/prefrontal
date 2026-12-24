//! `system_text` on core's `tool.catalog`: the scope gate, the answer and its
//! digests, and the pinned vectors in
//! `test-vectors/core-forwarding-catalog-v1/system-text.json`.

use std::cell::RefCell;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use cortexkit_role_tool_provider::catalog::SystemTextItem;
use prefrontal_core_store::session_scope::{
    ScopeHarness, ScopeParentRef, SessionScopeKind, SessionScopeRow,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
use subc_protocol::{ErrorBody, Principal};

use crate::forwarding_provider::answer_catalog_offering;
use crate::forwarding_provider::answer_catalog_offering_cached;
use crate::forwarding_provider::answer_catalog_with_text;
use crate::forwarding_provider::system_text::{
    codes, ResolvedText, SystemTextSource, TextFetch, TextRoute, TextSubject,
};
use crate::forwarding_provider::CatalogRenderCache;
use crate::forwarding_provider::ServedTools;
use crate::forwarding_provider::PRESET_HEAD;

const CORE: &str = prefrontal_core::MODULE_ID;
const HEAD_REF: &str = "0123456789abcdef0123456789abcdef";
const WORKER_REF: &str = "fedcba9876543210fedcba9876543210";
const AGENT: &str = "agent_ada";
const TASK: &str = "bg_worker_mason";
const HEAD_TEXT: &str = "You are Ada, the operator's head agent.";
const ROLE_TEXT: &str = "You are a mason: implement the brief and commit.";

fn repo_file(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

fn read_json(relative: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(repo_file(relative)).unwrap()).unwrap()
}

fn read_text(relative: &str) -> String {
    std::fs::read_to_string(repo_file(relative)).unwrap()
}

fn served() -> ServedTools {
    ServedTools::from_catalog_modules(&[read_json(
        "test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-entry.json",
    )])
}

fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.to_owned(),
    }
}

fn head_row() -> SessionScopeRow {
    SessionScopeRow {
        scope_ref: HEAD_REF.into(),
        kind: SessionScopeKind::Head,
        scope_epoch: 3,
        harness: ScopeHarness::Broca,
        agent_id: Some(AGENT.into()),
        task_id: None,
        bound_session: Some("broca:lineage_ada".into()),
        parent: None,
        removed_at: None,
    }
}

fn worker_row() -> SessionScopeRow {
    SessionScopeRow {
        scope_ref: WORKER_REF.into(),
        kind: SessionScopeKind::Worker,
        scope_epoch: 1,
        harness: ScopeHarness::Broca,
        agent_id: None,
        task_id: Some(TASK.into()),
        bound_session: Some("broca:lineage_worker".into()),
        parent: Some(ScopeParentRef {
            scope_ref: HEAD_REF.into(),
            scope_epoch: 3,
        }),
        removed_at: None,
    }
}

fn stamp_for(row: &SessionScopeRow) -> ScopeStamp {
    ScopeStamp::new(
        reserved(CORE),
        row.scope_ref.clone(),
        row.scope_epoch,
        match row.kind {
            SessionScopeKind::Head => ScopeKind::Head,
            SessionScopeKind::Worker => ScopeKind::Worker,
        },
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_agent_id(row.agent_id.clone())
            .with_delegates(row.agent_id.is_some()),
    )
    .with_owner_authorized(true)
}

#[test]
fn cached_runner_head_catalog_is_byte_equal_and_revalidates_inputs() {
    struct Source(RefCell<String>);
    impl SystemTextSource for Source {
        fn resolve(
            &self,
            subject: &TextSubject,
            composed: &[String],
        ) -> Result<ResolvedText, ErrorBody> {
            let TextSubject::Head { agent_id, .. } = subject else {
                panic!("head fixture")
            };
            Ok(ResolvedText {
                text: format!("{agent_id}: {} {composed:?}", self.0.borrow()),
                source: json!({"agent":agent_id, "revision":*self.0.borrow()}),
            })
        }
    }
    let cache = CatalogRenderCache::default();
    let source = Source(RefCell::new("persona-r1".into()));
    let modules = vec![
        json!({"module_id":"plexus", "roles":[{"role":"tool_provider", "tools":[{
            "name":"code_search", "schema":{"type":"object"}, "description":"Search code"
        }]}]}),
    ];
    let served = cache.served(&modules);
    let capabilities = json!(["plan/v1", "system-text/v1"]);
    for (agent, preset, excluded) in [
        ("agent_ada", crate::runner_head_tools::PRESET, "web_search"),
        ("agent_bob", PRESET_HEAD, "code_search"),
    ] {
        let mut row = head_row();
        row.agent_id = Some(agent.into());
        let stamp = stamp_for(&row);
        let owner = reserved(CORE);
        let scope = |_: &str| Ok(Some(row.clone()));
        let fetch = TextFetch {
            route: TextRoute {
                carrier: Some(&owner),
                stamp: Some(&stamp),
            },
            core_module_id: CORE,
            scope: &scope,
            rendering_carriers: &|_| Vec::new(),
            source: &source,
        };
        let request = json!({"preset":preset, "params":{"exclude":[excluded]}, "system_text":{"params":{"model":{"provider":"fixture", "id":"head-model"}}}});
        let fresh = answer_catalog_offering(&request, &served, Some(&fetch), true).unwrap();
        for _ in 0..3 {
            let hit = answer_catalog_offering_cached(
                &request,
                &cache.served(&modules),
                Some(&fetch),
                true,
                Some((&cache, &capabilities)),
            )
            .unwrap();
            assert_eq!(
                serde_json::to_vec(&hit).unwrap(),
                serde_json::to_vec(&fresh).unwrap()
            );
        }
        let mut digest_request = request.clone();
        digest_request["digest_only"] = json!(true);
        let fresh_digest =
            answer_catalog_offering(&digest_request, &served, Some(&fetch), true).unwrap();
        for _ in 0..3 {
            let cached_digest = answer_catalog_offering_cached(
                &digest_request,
                &served,
                Some(&fetch),
                true,
                Some((&cache, &capabilities)),
            )
            .unwrap();
            assert_eq!(
                serde_json::to_vec(&cached_digest).unwrap(),
                serde_json::to_vec(&fresh_digest).unwrap()
            );
        }
        let prior = cache.counts().1;
        let new_caps = json!(["plan/v1"]);
        answer_catalog_offering_cached(
            &request,
            &served,
            Some(&fetch),
            true,
            Some((&cache, &new_caps)),
        )
        .unwrap();
        assert_eq!(
            cache.counts().1,
            prior + 1,
            "runner capability changes invalidate"
        );
        *source.0.borrow_mut() = format!("{agent}-persona-r2");
        let changed = answer_catalog_offering_cached(
            &request,
            &served,
            Some(&fetch),
            true,
            Some((&cache, &capabilities)),
        )
        .unwrap();
        assert_ne!(
            changed, fresh,
            "freshly resolved persona text must not be hidden by a cache hit"
        );
        assert_eq!(
            changed,
            answer_catalog_offering(&request, &served, Some(&fetch), true).unwrap()
        );
        let removed_scope = |_: &str| Ok(None);
        let revoked = TextFetch {
            scope: &removed_scope,
            ..fetch
        };
        assert!(
            answer_catalog_offering_cached(
                &request,
                &served,
                Some(&revoked),
                true,
                Some((&cache, &capabilities))
            )
            .is_err(),
            "authorization runs even when an identical answer was cached"
        );
    }
    assert_eq!(cache.counts(), (1, 8));
    eprintln!("two heads, three identical full and digest fetches each: fresh renders=12 cached renders=4; source catalog builds=6 -> 1 (plus four deliberate invalidations)");
    let before = cache.counts();
    let mut unrelated = modules.clone();
    unrelated.push(json!({"module_id":"unrelated", "status":"changed"}));
    cache.served(&unrelated);
    assert_eq!(
        cache.counts(),
        before,
        "unrelated provider state is not a rendering input"
    );
    let mut changed = modules;
    changed[0]["roles"][0]["tools"][0]["description"] = json!("Updated schema documentation");
    assert_eq!(cache.served(&changed), served);
    assert_eq!(
        cache.counts(),
        before,
        "owner schema text does not change core's catalog"
    );
    changed[0]["capabilities"]["provides"] = json!(["call-yield/v1"]);
    let updated = cache.served(&changed);
    assert_ne!(updated, served);
    assert_eq!(
        cache.counts().0,
        2,
        "Plexus call-yield changes rebuild the reader relay descriptor"
    );
}

/// A text source with one persona text per agent and one text per role. Each
/// text ends with the composed tool names it was given, so a test sees that
/// the composition reached the resolution.
struct FakeSource {
    head_text: RefCell<String>,
    calls: RefCell<Vec<TextSubject>>,
}

impl FakeSource {
    fn new() -> Self {
        Self {
            head_text: RefCell::new(HEAD_TEXT.to_owned()),
            calls: RefCell::new(Vec::new()),
        }
    }
}

impl SystemTextSource for FakeSource {
    fn resolve(
        &self,
        subject: &TextSubject,
        composed_tools: &[String],
    ) -> Result<ResolvedText, ErrorBody> {
        self.calls.borrow_mut().push(subject.clone());
        let (base, source) = match subject {
            TextSubject::Head {
                agent_id, model, ..
            } => {
                assert_eq!(agent_id, AGENT, "only the stamped agent is ever resolved");
                (
                    self.head_text.borrow().clone(),
                    json!({"agent_id": agent_id, "model": model, "revision": "persona-r1"}),
                )
            }
            TextSubject::Worker { task_id, role, .. } => {
                assert_eq!(task_id, TASK);
                assert_eq!(role, "mason");
                (
                    ROLE_TEXT.to_owned(),
                    json!({"role": role, "revision": "role-r1"}),
                )
            }
        };
        Ok(ResolvedText {
            text: format!("{base}\n\nSession tools: {}.", composed_tools.join(", ")),
            source,
        })
    }
}

/// A route, the scope table and the source for one fetch.
struct Fixture {
    rows: HashMap<String, SessionScopeRow>,
    stamp: Option<ScopeStamp>,
    carrier: Option<Principal>,
    source: FakeSource,
}

#[test]
fn role_named_text_presets_authorize_the_same_subject() {
    for (fixture, presets, params) in [
        (
            Fixture::head(),
            vec!["head"],
            Value::Object(persona_params()),
        ),
        (
            Fixture::worker(),
            vec!["worker", "reader"],
            json!({"role": "mason"}),
        ),
    ] {
        for preset in presets {
            let answer = fixture
                .answer(&json!({
                    "params": {},
                    "system_text": {"preset": preset, "params": params},
                }))
                .unwrap();
            assert!(
                answer["system_text"]["text"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty()),
                "{preset}"
            );
        }
        let subjects = fixture.source.calls.borrow();
        for pair in subjects.windows(2) {
            assert_eq!(
                pair[0], pair[1],
                "presets must resolve the same scope, role and model"
            );
        }
    }
}

impl Fixture {
    fn head() -> Self {
        let row = head_row();
        Self {
            stamp: Some(stamp_for(&row)),
            carrier: Some(reserved("broca")),
            rows: [
                (HEAD_REF.to_owned(), row),
                (WORKER_REF.to_owned(), worker_row()),
            ]
            .into(),
            source: FakeSource::new(),
        }
    }

    fn worker() -> Self {
        Self {
            stamp: Some(stamp_for(&worker_row())),
            ..Self::head()
        }
    }

    fn answer(&self, arguments: &Value) -> Result<Value, ErrorBody> {
        let scope = |scope_ref: &str| Ok(self.rows.get(scope_ref).cloned());
        let fetch = TextFetch {
            route: TextRoute {
                carrier: self.carrier.as_ref(),
                stamp: self.stamp.as_ref(),
            },
            core_module_id: CORE,
            scope: &scope,
            rendering_carriers: &crate::scope_owner::rendering_carriers,
            source: &self.source,
        };
        answer_catalog_with_text(arguments, &served(), Some(&fetch))
    }

    fn refused(&self, arguments: &Value) -> ErrorBody {
        self.answer(arguments).unwrap_err()
    }
}

/// The plan item `provider` has in `list` of a fetch-plan vector plan.
fn plan_item(plan: &Value, list: &str, provider: &str) -> Value {
    plan[list]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| {
            item["provider"]
                .as_str()
                .is_some_and(|id| prefrontal_core::identity::same_module(id, provider))
        })
        .cloned()
        .unwrap()
}

/// Core's one fetch for the Broca head plan of `fetch-plan-v1`: its tool item
/// with its persona item as `system_text`, over the plan's composition.
fn head_request() -> Value {
    let plan = read_json("test-vectors/fetch-plan-v1/plans/broca-head.json");
    let tools = plan_item(&plan, "tool_items", CORE);
    let text = plan_item(&plan, "system_text_items", CORE);
    json!({
        "preset": tools["preset"],
        "params": tools["params"],
        "system_text": {"preset": text["preset"], "params": text["params"]},
        "composition": plan["composition"],
    })
}

struct RefusingTextPort(std::sync::atomic::AtomicUsize);

impl crate::fetch_plan::preflight::PreflightPort for RefusingTextPort {
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a std::path::Path,
        _: Value,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Value, crate::fetch_plan::preflight::PreflightError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async { panic!("unexpected unscoped catalog fetch") })
    }

    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a std::path::Path,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Value, crate::fetch_plan::preflight::PreflightError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async { panic!("unexpected describe") })
    }

    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a std::path::Path,
        _: Value,
        _: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Value, crate::fetch_plan::preflight::PreflightError>,
                > + Send
                + 'a,
        >,
    > {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Box::pin(async move {
            Err(crate::fetch_plan::preflight::PreflightError::Refused {
                module: module.into(),
                code: "provider_refusal".into(),
                message: "provider's exact words".into(),
                temporary: None,
            })
        })
    }
}

#[tokio::test]
async fn runner_head_core_system_text_and_digest_use_in_process_catalog_never_port() {
    let fixture = Fixture::head();
    let port = RefusingTextPort(Default::default());
    let request = head_request();
    let row = head_row();
    let scope = crate::flow_relay::HeadScope {
        agent_id: AGENT.into(),
        session_id: "lineage_ada".into(),
        harness: "broca".into(),
        scope_ref: row.scope_ref,
        scope_epoch: row.scope_epoch,
        attributes: stamp_for(&head_row()).attributes,
    };
    let plan = json!({
        "tool_items":[{"provider":CORE, "preset":request["preset"], "params":request["params"]}],
        "system_text_items":[{"provider":CORE, "preset":request["system_text"]["preset"], "params":request["system_text"]["params"]}],
        "composition":request["composition"],
    });
    for digest_only in [false, true] {
        let mut expected_request = request.clone();
        if digest_only {
            expected_request["digest_only"] = json!(true);
        }
        let answer = crate::runner_head_runtime::fetch_system_text_from(
            &port,
            std::path::Path::new("/project"),
            &scope,
            &plan["system_text_items"][0],
            &plan,
            digest_only,
            |arguments| std::future::ready(fixture.answer(&arguments)),
        )
        .await
        .unwrap();
        assert_eq!(answer, fixture.answer(&expected_request).unwrap());
        if digest_only {
            assert_eq!(
                answer["catalog_digest"],
                fixture.answer(&request).unwrap()["catalog_digest"]
            );
            assert!(answer.get("system_text").is_none());
        } else {
            assert!(answer["system_text"]["text"]
                .as_str()
                .unwrap()
                .contains("Ada"));
        }
    }
    assert_eq!(port.0.load(std::sync::atomic::Ordering::Relaxed), 0);

    let error = crate::runner_head_runtime::fetch_system_text_from(
        &port,
        std::path::Path::new("/project"),
        &scope,
        &json!({"provider":"external", "params":{}}),
        &plan,
        true,
        |_| {
            std::future::ready(Err(ErrorBody::new(
                "unexpected_local_fetch",
                "test failure",
            )))
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "provider_refusal");
    assert_eq!(error.message, "provider's exact words");
    assert_eq!(port.0.load(std::sync::atomic::Ordering::Relaxed), 1);
}

/// Core's text-only fetch for the Broca worker plan, as `fetch-plan-v1` pins it.
fn worker_request() -> Value {
    read_json("test-vectors/fetch-plan-v1/catalog-requests.json")["text-only"]["request"].clone()
}

fn worker_tools_request() -> Value {
    read_json("test-vectors/fetch-plan-v1/catalog-requests.json")["worker-tool-and-text"]["request"]
        .clone()
}

fn with_text_params(mut request: Value, params: Value) -> Value {
    request["system_text"]["params"] = params;
    request
}

fn persona_params() -> Map<String, Value> {
    head_request()["system_text"]["params"]
        .as_object()
        .unwrap()
        .clone()
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

// ---- serving ----

#[test]
fn a_head_scope_gets_its_persona_with_the_tool_names_of_its_preset() {
    let fixture = Fixture::head();
    let answer = fixture.answer(&head_request()).unwrap();

    // The whole answer decodes as commons tool-provider 0.4.5, the version
    // that makes `tool_names` required beside `text`.
    let decoded: cortexkit_role_tool_provider::catalog::CatalogAnswer =
        serde_json::from_value(answer.clone()).unwrap();
    let tools: Vec<&str> = decoded
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect();
    assert_eq!(tools, ["sidekick"], "web_search is excluded");
    let text = decoded.system_text.expect("system_text answered");
    assert_eq!(
        text.tool_names.as_deref(),
        Some(&["sidekick".to_string()][..]),
        "tool_names are the preset's tools in this reply"
    );
    let body = text.text.unwrap();
    assert!(body.starts_with(HEAD_TEXT), "{body}");
    assert!(
        body.ends_with("Session tools: bash, bash_status, browser_use, computer_use, ctx_memory, ctx_note, ctx_search, edit, read."),
        "the persona is resolved against the composition's final tool names: {body}"
    );
    assert_eq!(text.item_digest, sha256_hex(body.as_bytes()));
    let composition_digest = read_text("test-vectors/fetch-plan-v1/compositions/broca-head.sha256");
    assert_eq!(
        text.composition_digest.as_deref(),
        Some(composition_digest.as_str())
    );
    assert_eq!(
        decoded.composition_digest.as_deref(),
        Some(composition_digest.as_str())
    );
    assert_eq!(
        text.preflight_digest,
        prefrontal_core::rfc8785::canonical_digest(&json!({
            "preset": "head",
            "params": persona_params(),
            "source": {
                "agent_id": AGENT,
                "model": {"provider": "anthropic", "id": "claude-opus-5", "variant": "max"},
                "revision": "persona-r1",
            },
        }))
        .unwrap()
    );
}

#[test]
fn a_worker_scope_gets_its_role_text_and_an_empty_tool_list() {
    let fixture = Fixture::worker();
    let answer = fixture.answer(&worker_request()).unwrap();
    let decoded: cortexkit_role_tool_provider::catalog::CatalogAnswer =
        serde_json::from_value(answer).unwrap();
    assert!(
        decoded.tools.is_empty(),
        "a text-only fetch answers no tools"
    );
    let text = decoded.system_text.unwrap();
    assert_eq!(text.tool_names, Some(Vec::new()));
    let body = text.text.unwrap();
    assert!(body.starts_with(ROLE_TEXT), "{body}");
    assert!(!body.contains(HEAD_TEXT), "no agent text on a worker scope");
    assert_eq!(
        text.composition_digest.as_deref(),
        Some(
            read_text("test-vectors/fetch-plan-v1/compositions/text-only-and-hook-only.sha256")
                .as_str()
        )
    );
    assert!(matches!(
        fixture.source.calls.borrow().as_slice(),
        [TextSubject::Worker { .. }]
    ));
}

#[test]
fn a_broca_worker_scope_fetches_sidekick_and_knowhow_with_its_role_text() {
    let fixture = Fixture::worker();
    let answer = fixture.answer(&worker_tools_request()).unwrap();
    let names: Vec<_> = answer["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["ask", "notify", "knowhow", "sidekick"]);
    let sidekick = answer["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "sidekick")
        .unwrap();
    assert_eq!(sidekick["input_schema"]["required"], json!(["tasks"]));
    assert_eq!(
        sidekick["input_schema"]["properties"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["background", "tasks", "title"]
    );
    assert_eq!(sidekick["reply"], json!({"max_ms": 120_000}));
    assert_eq!(
        answer["system_text"]["tool_names"],
        json!(["ask", "knowhow", "notify", "sidekick"])
    );
    assert!(matches!(
        fixture.source.calls.borrow().as_slice(),
        [TextSubject::Worker { .. }]
    ));
}

#[test]
fn the_owner_may_fetch_and_equal_inputs_give_identical_bytes() {
    let mut fixture = Fixture::head();
    let broca = fixture.answer(&head_request()).unwrap();
    fixture.carrier = Some(reserved(CORE));
    let owner = fixture.answer(&head_request()).unwrap();
    assert_eq!(
        serde_json::to_vec(&broca).unwrap(),
        serde_json::to_vec(&owner).unwrap()
    );
}

#[test]
fn digest_only_matches_the_full_answer_and_moves_when_the_persona_text_changes() {
    let fixture = Fixture::head();
    let full = fixture.answer(&head_request()).unwrap();
    let mut digest_request = head_request();
    digest_request["digest_only"] = json!(true);
    let before = fixture.answer(&digest_request).unwrap();
    assert_eq!(
        before,
        json!({"generation": full["generation"], "catalog_digest": full["catalog_digest"]})
    );

    *fixture.source.head_text.borrow_mut() = format!("{HEAD_TEXT} Now terser.");
    let after = fixture.answer(&digest_request).unwrap();
    assert_eq!(
        after["generation"], before["generation"],
        "the tools did not change"
    );
    assert_ne!(
        after["catalog_digest"], before["catalog_digest"],
        "catalog_digest covers the system_text item"
    );
    // Every fetch resolves afresh: nothing is reused between fetches.
    assert_eq!(fixture.source.calls.borrow().len(), 3);
}

// ---- refusals, one per condition ----

#[test]
fn params_naming_another_agent_are_refused() {
    let fixture = Fixture::head();
    let mut params = persona_params();
    params.insert("agent_id".into(), json!("agent_mallory"));
    let error = fixture.refused(&with_text_params(head_request(), Value::Object(params)));
    assert_eq!(error.code, codes::AGENT_MISMATCH, "{error:?}");
    assert!(
        fixture.source.calls.borrow().is_empty(),
        "nothing is resolved"
    );

    // Naming the stamped agent itself selects nothing new and is served.
    let mut own = persona_params();
    own.insert("agent_id".into(), json!(AGENT));
    fixture
        .answer(&with_text_params(head_request(), Value::Object(own)))
        .unwrap();

    // A worker scope has no agent to name.
    let worker = Fixture::worker();
    let error = worker.refused(&with_text_params(
        worker_request(),
        json!({"role": "mason", "agent_id": AGENT}),
    ));
    assert_eq!(error.code, codes::AGENT_MISMATCH, "{error:?}");
}

#[test]
fn a_head_stamp_without_an_agent_id_is_refused() {
    let mut fixture = Fixture::head();
    fixture.stamp.as_mut().unwrap().attributes = ScopeAttributes::default();
    let error = fixture.refused(&head_request());
    assert_eq!(error.code, codes::AGENT_REQUIRED, "{error:?}");
}

#[test]
fn a_stamp_naming_an_agent_the_scope_does_not_belong_to_is_refused() {
    let mut fixture = Fixture::head();
    fixture.stamp.as_mut().unwrap().attributes.agent_id = Some("agent_mallory".into());
    let error = fixture.refused(&head_request());
    assert_eq!(error.code, codes::AGENT_MISMATCH, "{error:?}");
}

#[test]
fn an_unlisted_carrier_is_refused() {
    for carrier in [
        // Listed on the scope as a targeted carrier, but not a rendering one.
        Some(reserved("aft")),
        Some(reserved("plexus")),
        Some(Principal::Direct),
        None,
    ] {
        let mut fixture = Fixture::head();
        fixture.carrier = carrier.clone();
        let error = fixture.refused(&head_request());
        assert_eq!(
            error.code,
            codes::CARRIER_NOT_PERMITTED,
            "{carrier:?}: {error:?}"
        );
        assert!(fixture.source.calls.borrow().is_empty());
    }
    // An OpenCode head lists no rendering carrier: its plugin reads
    // persona.material as before, and Broca is refused there.
    let mut fixture = Fixture::head();
    fixture.rows.get_mut(HEAD_REF).unwrap().harness = ScopeHarness::OpenCode;
    let error = fixture.refused(&head_request());
    assert_eq!(error.code, codes::CARRIER_NOT_PERMITTED, "{error:?}");
}

#[test]
fn a_route_outside_a_live_core_scope_is_refused() {
    let mut fixture = Fixture::head();
    fixture.stamp = None;
    assert_eq!(fixture.refused(&head_request()).code, codes::SCOPE_REQUIRED);

    let mut fixture = Fixture::head();
    fixture.stamp.as_mut().unwrap().owner = reserved("magic-context");
    assert_eq!(
        fixture.refused(&head_request()).code,
        codes::SCOPE_NOT_OWNED
    );

    let mut fixture = Fixture::head();
    fixture.stamp.as_mut().unwrap().scope_ref = "ffffffffffffffffffffffffffffffff".into();
    assert_eq!(
        fixture.refused(&head_request()).code,
        codes::SCOPE_NOT_OWNED
    );

    let mut fixture = Fixture::head();
    fixture.rows.get_mut(HEAD_REF).unwrap().removed_at = Some(9);
    assert_eq!(
        fixture.refused(&head_request()).code,
        codes::SCOPE_NOT_OWNED
    );

    let mut fixture = Fixture::head();
    fixture.stamp.as_mut().unwrap().scope_epoch = 2;
    assert_eq!(
        fixture.refused(&head_request()).code,
        codes::SCOPE_EPOCH_MISMATCH
    );
}

#[test]
fn a_head_persona_without_a_model_is_refused_by_name() {
    let fixture = Fixture::head();
    let error = fixture.refused(&with_text_params(head_request(), json!({})));
    assert_eq!(error.code, codes::MODEL_REQUIRED, "{error:?}");
    let error = fixture.refused(&with_text_params(
        head_request(),
        json!({"model": {"provider": "anthropic"}}),
    ));
    assert_eq!(
        crate::tool_provider_errors::invalid_request_field(&error),
        Some("system_text.params.model.id")
    );
}

#[test]
fn the_preset_must_match_the_scope_kind() {
    let head = Fixture::head();
    let mut request = head_request();
    request["system_text"] = json!({"preset": "worker", "params": {"role": "mason"}});
    assert_eq!(
        crate::tool_provider_errors::invalid_request_field(&head.refused(&request)),
        Some("system_text.preset")
    );
    let worker = Fixture::worker();
    let mut request = worker_request();
    request["system_text"] = json!({"preset": "head", "params": persona_params()});
    assert_eq!(
        crate::tool_provider_errors::invalid_request_field(&worker.refused(&request)),
        Some("system_text.preset")
    );
}

#[test]
fn a_digest_only_fetch_is_gated_like_a_full_one() {
    let mut fixture = Fixture::head();
    fixture.carrier = Some(reserved("aft"));
    let mut request = head_request();
    request["digest_only"] = json!(true);
    assert_eq!(fixture.refused(&request).code, codes::CARRIER_NOT_PERMITTED);
}

// ---- vectors ----

fn windows_system_text_vectors(mut pinned: Value) -> Value {
    // The pinned material and composition stay the same. Sidekick's three
    // native root patterns change its schema digest and both catalog digests.
    for (name, unix_digest, windows_digest) in [
        (
            "head-persona",
            "3645a066689328b15fc46ec427238db156df4d36e6fa9f08b3681202aef78bbf",
            "0331bbee5ce3c12082e3776d177b455af1d459132282f9304cb1c28f2748239f",
        ),
        (
            "worker-role",
            "221dd0637831809af932a2de6e93f327a4e83d30c29e80ccd86fe6b4b9acab59",
            "ed22f12a76198396a8f8711f876afd5b81fe38f4cacd933bf2a93c0929f2dc67",
        ),
    ] {
        let case = &mut pinned[name];
        let sidekick = case["answer"]["tools"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|tool| tool["name"] == "sidekick")
            .unwrap();
        let variants = sidekick["input_schema"]["properties"]["tasks"]["items"]["oneOf"]
            .as_array_mut()
            .unwrap();
        assert_eq!(variants.len(), 3);
        for variant in variants {
            let pattern = &mut variant["properties"]["root"]["pattern"];
            assert_eq!(*pattern, "^/");
            *pattern = json!(r"^(?:[A-Za-z]:[/\\]|[/\\]{2}[^/\\]+[/\\][^/\\]+)");
        }
        assert_eq!(
            sidekick["schema_digest"],
            "8c7cb0d028c249a7638459bbc3ff1c52fed757fbee35c2312e027a4123a9a360"
        );
        sidekick["schema_digest"] =
            json!("8f3869b64c9ade65e7f2e5f6bac18c3fa3c17026c6e96c6ad27b5547171499df");
        for answer in ["answer", "digest_only_answer"] {
            assert_eq!(case[answer]["catalog_digest"], unix_digest);
            case[answer]["catalog_digest"] = json!(windows_digest);
        }
    }
    pinned
}

/// The pinned head persona and worker role answers. Set
/// `PREFRONTAL_WRITE_VECTORS=1` to rewrite the file after an intended change,
/// on a non-Windows host, then review the diff.
#[test]
fn system_text_answers_match_their_vectors() {
    let cases = [
        ("head-persona", Fixture::head(), head_request(), head_row()),
        (
            "worker-role",
            Fixture::worker(),
            worker_tools_request(),
            worker_row(),
        ),
    ];
    let mut computed = Map::new();
    for (name, fixture, request, row) in cases {
        let mut answer = fixture.answer(&request).unwrap();
        let mut digest_request = request.clone();
        digest_request["digest_only"] = json!(true);
        let mut digest_only = fixture.answer(&digest_request).unwrap();
        // The generation is an opaque revision of the whole served catalog, so any
        // persona or role edit moves it. Pin its shape and its agreement between the
        // full and digest-only answers, not its bytes.
        let generation = answer["generation"].as_str().unwrap().to_owned();
        assert!(
            generation.len() == 64 && generation.bytes().all(|b| b.is_ascii_hexdigit()),
            "{name}: generation is not a sha256 hex string: {generation}"
        );
        assert_eq!(digest_only["generation"], json!(generation), "{name}");
        answer["generation"] = json!("@GENERATION@");
        digest_only["generation"] = json!("@GENERATION@");
        let item: SystemTextItem = serde_json::from_value(request["system_text"].clone()).unwrap();
        let subject = fixture.source.calls.borrow()[0].clone();
        let resolved = fixture
            .source
            .resolve(
                &subject,
                &crate::forwarding_provider::system_text::composed_tool_names(
                    request["composition"].as_object(),
                ),
            )
            .unwrap();
        computed.insert(
            name.to_owned(),
            json!({
                "scope": {
                    "kind": match row.kind { SessionScopeKind::Head => "head", SessionScopeKind::Worker => "worker" },
                    "ref": row.scope_ref,
                    "scope_epoch": row.scope_epoch,
                    "agent_id": row.agent_id,
                    "carrier": fixture.carrier,
                },
                "resolved": {"preset": item.preset, "text": resolved.text, "source": resolved.source},
                "request": request,
                "answer": answer,
                "digest_only_answer": digest_only,
            }),
        );
    }
    let computed = Value::Object(computed);
    let path = repo_file("test-vectors/core-forwarding-catalog-v1/system-text.json");
    if let Some(path) = std::env::var_os("PREFRONTAL_SYSTEM_TEXT_SAMPLE") {
        let mut bytes = serde_json::to_string_pretty(&computed).unwrap();
        bytes.push('\n');
        std::fs::write(path, bytes).unwrap();
        return;
    }
    if std::env::var_os("PREFRONTAL_WRITE_VECTORS").is_some() {
        assert!(!cfg!(windows), "the file pins the non-Windows catalog");
        let mut bytes = serde_json::to_string_pretty(&computed).unwrap();
        bytes.push('\n');
        std::fs::write(&path, bytes).unwrap();
    }
    let pinned: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let pinned = if cfg!(windows) {
        windows_system_text_vectors(pinned)
    } else {
        pinned
    };
    let current = crate::test_paths::current_sample_identity(&pinned);
    assert_eq!(
        crate::test_paths::current_sample_identity(&computed),
        current,
        "live catalog replies must match the recorded vectors"
    );

    // Digests a second way: item_digest is SHA-256 of the text, the
    // composition digest is the fetch-plan file's, and digest_only carries
    // the full answer's catalog_digest.
    for (name, composition) in [
        ("head-persona", "broca-head"),
        ("worker-role", "broca-worker"),
    ] {
        let case = &pinned[name];
        let text = &case["answer"]["system_text"];
        assert_eq!(
            text["item_digest"],
            json!(sha256_hex(text["text"].as_str().unwrap().as_bytes()))
        );
        assert_eq!(
            text["composition_digest"],
            json!(read_text(&format!(
                "test-vectors/fetch-plan-v1/compositions/{composition}.sha256"
            )))
        );
        assert_eq!(
            case["digest_only_answer"]["catalog_digest"],
            case["answer"]["catalog_digest"]
        );
    }
}

// ---- the plan's persona model and the send's model ----

#[test]
fn the_pinned_first_sends_carry_the_model_their_plan_names() {
    for send in ["broca-head-first-send", "broca-worker-first-send"] {
        let mut send = read_json(&format!("test-vectors/fetch-plan-v1/sends/{send}.json"));
        let catalog_model =
            json!({"provider": send["model"]["provider"], "model": send["model"]["model"]});
        // The head vector predates AFT's model selector; live head plans carry
        // both the catalog model and the persona model.
        if send["plan"]["tool_items"][0]["params"]["model"].is_null() {
            send["plan"]["tool_items"][0]["params"]["model"] = catalog_model;
        }
        assert_eq!(
            crate::forwarding_provider::system_text::check_plan_model(
                &send["plan"],
                &send["model"]
            ),
            Ok(())
        );
    }
}

#[test]
fn a_send_whose_model_differs_from_the_plans_persona_model_is_caught() {
    let send = read_json("test-vectors/fetch-plan-v1/sends/broca-head-first-send.json");
    for (field, value) in [
        ("provider", json!("openai")),
        ("model", json!("claude-sonnet-5")),
        ("variant", json!("low")),
    ] {
        let mut model = send["model"].clone();
        model[field] = value;
        let mismatch =
            crate::forwarding_provider::system_text::check_plan_model(&send["plan"], &model)
                .unwrap_err();
        assert_eq!(mismatch.list, "system_text_items", "{field}");
        assert_eq!(
            mismatch.provider,
            prefrontal_core::LEGACY_MODULE_ID,
            "{field}"
        );
    }
    // A plan that states no variant accepts any variant on the send.
    let mut plan = send["plan"].clone();
    for item in plan["system_text_items"].as_array_mut().unwrap() {
        if let Some(model) = item.pointer_mut("/params/model") {
            model.as_object_mut().unwrap().remove("variant");
        }
    }
    let mut model = send["model"].clone();
    model["variant"] = json!("low");
    assert_eq!(
        crate::forwarding_provider::system_text::check_plan_model(&plan, &model),
        Ok(())
    );
    // A worker role has no persona-model pin, but its AFT catalog is tied to
    // the routed provider and model id, independent of the send's variant.
    let worker = read_json("test-vectors/fetch-plan-v1/sends/broca-worker-first-send.json");
    let mut model = worker["model"].clone();
    model["variant"] = json!("low");
    assert_eq!(
        crate::forwarding_provider::system_text::check_plan_model(&worker["plan"], &model),
        Ok(())
    );
    for (field, value) in [("provider", "openai"), ("model", "gpt-5.5")] {
        let mut model = worker["model"].clone();
        model[field] = json!(value);
        let mismatch =
            crate::forwarding_provider::system_text::check_plan_model(&worker["plan"], &model)
                .unwrap_err();
        assert_eq!(mismatch.list, "tool_items");
        assert_eq!(mismatch.provider, "aft");
    }
}

#[test]
fn presetless_system_text_serves_the_scoped_default_for_heads_and_workers() {
    for (fixture, mut request) in [
        (Fixture::head(), head_request()),
        (Fixture::worker(), worker_request()),
    ] {
        let named = fixture.answer(&request).unwrap();
        request["system_text"]
            .as_object_mut()
            .unwrap()
            .remove("preset");
        let default = fixture.answer(&request).unwrap();
        assert_eq!(default["system_text"]["text"], named["system_text"]["text"]);
        assert_eq!(
            default["system_text"]["item_digest"],
            named["system_text"]["item_digest"]
        );
        assert_eq!(
            default["system_text"]["tool_names"],
            named["system_text"]["tool_names"]
        );
        assert!(!default["system_text"]["text"].as_str().unwrap().is_empty());
    }
}

#[test]
fn presetless_head_text_matches_the_kits_named_default_check() {
    let fixture = Fixture::head();
    let mut request = head_request();
    request.as_object_mut().unwrap().remove("preset");
    request["system_text"]
        .as_object_mut()
        .unwrap()
        .remove("preset");
    let first = fixture.answer(&request).unwrap();
    let repeated = fixture.answer(&request).unwrap();
    assert!(!first["system_text"]["text"].as_str().unwrap().is_empty());
    assert_eq!(
        first["system_text"]["item_digest"],
        repeated["system_text"]["item_digest"]
    );
    assert_eq!(
        first["system_text"]["item_digest"],
        sha256_hex(first["system_text"]["text"].as_str().unwrap().as_bytes())
    );
    request["system_text"]["preset"] = json!("head");
    let named_default = fixture.answer(&request).unwrap();
    for field in ["text", "item_digest"] {
        assert_eq!(
            first["system_text"][field],
            named_default["system_text"][field]
        );
    }
}
