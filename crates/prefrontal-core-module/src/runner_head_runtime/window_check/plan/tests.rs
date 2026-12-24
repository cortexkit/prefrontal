use super::*;
use crate::fetch_plan::{
    plan::{build_plan, RunnerCapabilities},
    preflight::{ManifestCache, PreflightError},
};
use serde_json::json;
use std::{future::Future, pin::Pin, sync::Arc};

struct Aft {
    serves_read: bool,
}

type Answer<'a> = Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

impl PreflightPort for Aft {
    fn describe<'a>(&'a self, _: &'a str, _: &'a Path) -> Answer<'a> {
        Box::pin(async { Ok(json!({})) })
    }

    fn catalog<'a>(&'a self, module: &'a str, _: &'a Path, request: Value) -> Answer<'a> {
        Box::pin(async move {
            assert_eq!(module, AFT_PROVIDER);
            assert_eq!(request, json!({"preset":"reader", "params":{}}));
            let mut catalog: Value = serde_json::from_str(include_str!(
                "../../../../tests/fixtures/repository-reader-catalog.json"
            ))
            .unwrap();
            if !self.serves_read {
                catalog["tools"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|tool| tool["name"] != "read");
            }
            Ok(catalog)
        })
    }
}

#[tokio::test]
async fn window_check_plan_is_aft_reader_and_needs_its_read_tool() {
    for serves_read in [true, false] {
        let preflight =
            Preflighter::new(Arc::new(ManifestCache::new()), Aft { serves_read }, "test");
        let mut spec = PlanSpec {
            readers: vec!["test-chat-views".into()],
            runner_capabilities: RunnerCapabilities {
                declares_app_readers: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let outcome = confine_plan(&mut spec, &preflight, Path::new("/project")).await;
        if serves_read {
            outcome.unwrap();
            assert_eq!(spec.tool_items.len(), 1);
            assert_eq!(spec.tool_items[0].item.preset.as_deref(), Some("reader"));
            assert!(spec.tool_items[0]
                .tools
                .iter()
                .any(|tool| tool.name == "read"));
            assert!(spec.non_person);
            assert_eq!(build_plan(&spec).unwrap().value["readers"], json!([]));
        } else {
            assert_eq!(outcome.unwrap_err().code, "window_canary_read_unavailable");
            assert!(spec.tool_items.is_empty());
        }
    }
}
