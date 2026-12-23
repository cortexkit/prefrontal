use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use serde_json::{json, Map, Value};

use super::preflight::{PreflightError, PreflightPort, Preflighter};

pub(crate) fn sample(path: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/plexus-tool-catalog-call-key-v1")
        .join(path);
    serde_json::from_slice(&std::fs::read(&path).unwrap())
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

pub(crate) struct CatalogPort<'a> {
    pub(crate) replies: &'a [(Value, Value)],
    pub(crate) count: Arc<AtomicUsize>,
}

impl PreflightPort for CatalogPort<'_> {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> crate::BoxFuture<'a, Result<Value, PreflightError>> {
        assert_eq!(module, "plexus");
        self.count.fetch_add(1, Ordering::Relaxed);
        let (_, reply) = self
            .replies
            .iter()
            .find(|(args, _)| args == &request)
            .unwrap_or_else(|| panic!("no Plexus sample for {request}"));
        Box::pin(async move { Ok(reply.clone()) })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> crate::BoxFuture<'a, Result<Value, PreflightError>> {
        assert_eq!(module, "plexus");
        Box::pin(async {
            Ok(json!({"implementation_version":"test", "majors":[{
            "version":"tool-provider/v1", "stability":"alpha", "ops":["tool.catalog"]
        }], "tool_capabilities":["code.search.public/v1", "plexus:code.search/v1"]}))
        })
    }
}

#[tokio::test]
async fn plexus_call_key_preflight_decodes_and_caches_every_catalog_sample() {
    let searches = &["web_search", "code_search"][..];
    let flow = &[
        "catalog",
        "invoke",
        "github",
        "github_read",
        "github_react",
        "github_watch",
        "events_get",
        "web_search",
        "code_search",
    ][..];
    for (path, preset, params, names) in [
        ("tool-catalog-presets/head", "head", json!({}), searches),
        ("tool-catalog-presets/worker", "worker", json!({}), searches),
        (
            "tool-catalog-presets/reader",
            "reader",
            json!({}),
            &["code_search"][..],
        ),
        ("tool-catalog-presets/flow", "flow", json!({}), flow),
        ("tool-catalog-presets/no-preset", "", json!({}), &[][..]),
        ("tool-catalog-selection/head", "head", json!({}), searches),
        (
            "tool-catalog-selection/head-tools",
            "head",
            json!({"tools":["code_search", "web_search"]}),
            searches,
        ),
        (
            "tool-catalog-selection/head-direct-web",
            "head",
            json!({"tools":["code_search", "web_search"], "direct":["web_search"]}),
            &["web_search"][..],
        ),
        (
            "tool-catalog-selection/head-direct-empty",
            "head",
            json!({"tools":["code_search", "web_search"], "direct":[]}),
            &[][..],
        ),
        (
            "tool-catalog-selection/reader-code",
            "reader",
            json!({"tools":["code_search"]}),
            &["code_search"][..],
        ),
        ("plexus-tool-views-v1/catalog", "", json!({}), searches),
    ] {
        let mut request = json!({"params":params});
        if !preset.is_empty() {
            request["preset"] = json!(preset);
        }
        if path.starts_with("tool-catalog-selection/") {
            let mut captured_request = sample(&format!("{path}.request.json"));
            if captured_request.get("params").is_none() {
                captured_request["params"] = json!({});
            }
            assert_eq!(request, captured_request, "{path}");
        }
        let reply = sample(&format!("{path}.reply.json"));
        if path.ends_with("/no-preset") {
            assert!(reply.get("capabilities").is_none());
        } else {
            assert_eq!(reply["capabilities"], json!({"call_key":true}), "{path}");
        }
        let replies = [(request, reply.clone())];
        let count = Arc::new(AtomicUsize::new(0));
        let port = CatalogPort {
            replies: &replies,
            count: count.clone(),
        };
        let reader = Preflighter::new(Default::default(), port, "test");
        for _ in 0..2 {
            let manifest = reader
                .manifest(
                    "plexus",
                    Path::new("/project"),
                    preset,
                    params.as_object().unwrap(),
                    false,
                )
                .await
                .unwrap_or_else(|error| panic!("{path}: {error}"));
            assert_eq!(
                manifest
                    .tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                names,
                "{path}"
            );
            assert_eq!(
                manifest.catalog_tools,
                *reply["tools"].as_array().unwrap(),
                "{path}"
            );
            let stamp = manifest.fingerprint().unwrap();
            assert_eq!(stamp.generation.as_ref(), reply.get("generation"), "{path}");
            assert_eq!(stamp.catalog_digest, reply["catalog_digest"], "{path}");
        }
        assert_eq!(count.load(Ordering::Relaxed), 1, "{path}");
    }
}

#[tokio::test]
async fn plexus_call_key_sidekick_provider_items_use_reader_catalog() {
    let discovery = sample("tool-catalog-presets/no-preset.reply.json");
    let reader = sample("tool-catalog-presets/reader.reply.json");
    let replies = [
        (json!({"params":{}}), discovery),
        (json!({"preset":"reader", "params":{}}), reader.clone()),
    ];
    let port = CatalogPort {
        replies: &replies,
        count: Default::default(),
    };
    let preflighter = Preflighter::new(Default::default(), port, "test");
    let module = json!({
        "module_id":"plexus",
        "capabilities":{"provides":["tool-provider/v1", "call-modes/v1"]},
        "roles":[{"role":"tool_provider", "tools":reader["tools"]}]
    });
    let (items, codemode) = crate::sidekick_lane_plan::provider_items(
        &preflighter,
        &[module],
        Path::new("/project"),
        true,
        None,
        true,
    )
    .await
    .unwrap();
    assert!(codemode.is_none());
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].item.provider, "plexus");
    assert_eq!(items[0].item.preset.as_deref(), Some("reader"));
    assert_eq!(items[0].item.params, Map::new());
    assert_eq!(items[0].tools.len(), 1);
    assert_eq!(items[0].tools[0].name, "code_search");
}
