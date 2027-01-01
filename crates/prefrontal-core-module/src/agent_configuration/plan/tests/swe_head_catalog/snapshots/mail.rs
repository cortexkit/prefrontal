use super::*;

use crate::agent_configuration::test_support::{apple_mail_recording, gmail_recording};
use crate::fetch_plan::mail;
use crate::runner_head_refresh::AcceptedHead;
use prefrontal_core_store::mail_notice::{MailAssignment, MailNoticeAbout};

struct MailCatalog {
    discovery: Value,
    gmail: Value,
}

impl PreflightPort for MailCatalog {
    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            Ok(if module == "cerebellum" {
                apple_mail_recording("role")["response"].clone()
            } else {
                gmail_recording("role-describe")["reply"]["body"].clone()
            })
        })
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            let pair = if module == "cerebellum" {
                &self.discovery
            } else {
                &self.gmail
            };
            let recorded = &pair["request"]["arguments"];
            assert_eq!(
                serde_json::to_vec(&request["params"]).unwrap(),
                serde_json::to_vec(&recorded["params"]).unwrap()
            );
            Ok(if module == "cerebellum" {
                assert!(request.get("preset").is_none());
                if self.discovery["response"].is_null() {
                    return Err(PreflightError::Transport {
                        module: module.to_owned(),
                        stage: "tool.catalog",
                        code: "fixture_unavailable".into(),
                        message: String::new(),
                    });
                }
                self.discovery["response"].clone()
            } else {
                assert_eq!(request["preset"], "head");
                self.gmail["reply"]["body"].clone()
            })
        })
    }
}

#[tokio::test]
async fn mail_catalog_keeps_the_accepted_reader_when_a_second_reader_is_added() {
    let head = Head::new("swe-head");
    publish_catalog(&head.runtime, head.root(), &published_pins(head.root())).await;
    let (fresh, _, _, _) = head
        .compose_with(&head.capture(), false, Services::default())
        .await;
    let gmail = gmail_recording("head-empty-params");
    let mut discovery = apple_mail_recording("discovery");
    let mut extra = discovery["response"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| mail::is_mail_tool(tool))
        .unwrap()
        .clone();
    let first = extra["name"].as_str().unwrap().to_owned();
    extra["name"] = json!("second_mail_reader");
    let assigned = ["cerebellum".to_owned()].into();
    let modules = [json!({"module_id":"cerebellum","ready":true,
        "capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}})];
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        MailCatalog {
            discovery: discovery.clone(),
            gmail: gmail.clone(),
        },
        "test",
    );
    let mut initial = fresh.clone();
    mail::add_to_plan(&mut initial, &preflighter, &modules, head.root(), &assigned)
        .await
        .unwrap();
    let binding = head.adopt(&build_plan(&initial).unwrap(), false);

    discovery["response"]["tools"]
        .as_array_mut()
        .unwrap()
        .push(extra);
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        MailCatalog {
            discovery: discovery.clone(),
            gmail: gmail.clone(),
        },
        "test",
    );
    let mut unconfigured = fresh.clone();
    mail::add_to_plan(
        &mut unconfigured,
        &preflighter,
        &modules,
        head.root(),
        &assigned,
    )
    .await
    .unwrap();
    let selection = |spec: &PlanSpec| {
        HeadSelection::from_plan(&build_plan(spec).unwrap().value)
            .unwrap()
            .unwrap_or_default()
            .mail
    };
    assert!(selection(&unconfigured).is_empty());

    let preflighter = preflighter.with_accepted_head(Some(
        AcceptedHead::load(&head.runtime.store, &binding, 2).unwrap(),
    ));
    let mut refresh = fresh.clone();
    mail::add_to_plan(&mut refresh, &preflighter, &modules, head.root(), &assigned)
        .await
        .unwrap();
    assert_eq!(
        selection(&refresh),
        [("cerebellum".to_owned(), first.clone())].into(),
        "the accepted reader disappeared from the ambiguous Mail catalog"
    );
    assert!(
        mail::guide_manifest(&preflighter, head.root(), "cerebellum", &first)
            .await
            .is_some()
    );

    let compose = async |discovery: Value, modules: &[Value], now: i64| {
        let accepted = AcceptedHead::load(&head.runtime.store, &binding, now).unwrap();
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            MailCatalog {
                discovery,
                gmail: gmail.clone(),
            },
            "test",
        )
        .with_accepted_head(Some(accepted));
        let mut spec = fresh.clone();
        mail::add_to_plan(&mut spec, &preflighter, modules, head.root(), &assigned)
            .await
            .unwrap();
        spec
    };
    let grace = crate::fetch_plan::app_server::ABSENCE_GRACE_MS;
    let mut offline = discovery.clone();
    offline["response"] = Value::Null;
    assert_eq!(
        selection(&compose(offline, &modules, 2).await),
        [("cerebellum".to_owned(), first.clone())].into()
    );
    discovery["response"]["tools"] = json!([]);
    assert!(selection(&compose(discovery.clone(), &modules, 2).await).is_empty());

    let absent = compose(discovery.clone(), &[], 2).await;
    assert_eq!(
        selection(&absent),
        [("cerebellum".to_owned(), first)].into()
    );
    let _ = head.send(&binding, 2, &build_plan(&absent).unwrap()).await;
    assert!(!selection(&compose(discovery.clone(), &[], 2 + grace - 1).await).is_empty());
    assert!(selection(&compose(discovery, &[], 2 + grace).await).is_empty());
}

#[tokio::test]
async fn assigned_mail_changes_program_tools_but_not_prompt_bytes_or_direct_tools() {
    let head = Head::new("swe-head");
    publish_catalog(&head.runtime, head.root(), &published_pins(head.root())).await;
    let input = head.capture();
    let (mut spec, before, _, model) = head.compose_with(&input, false, Services::default()).await;
    let original = HeadSelection::from_plan(&before.value).unwrap();
    let text = head.render(&spec, model.clone(), &input, original.as_ref());
    let store = &head.runtime.store;
    let discovery = apple_mail_recording("discovery");
    let apple = &discovery["response"];
    let apple_tool = apple["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| mail::is_mail_tool(tool))
        .unwrap();
    let apple_tool_name = apple_tool["name"].as_str().unwrap().to_owned();
    let apple_guide = apple["capability_guides"][mail::CAPABILITY]["guide"]
        .as_str()
        .unwrap()
        .to_owned();
    let gmail = gmail_recording("head-empty-params");
    let google = &gmail["reply"]["body"];
    let gmail_tool = google["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| mail::is_mail_tool(tool))
        .unwrap();
    let gmail_tool_name = gmail_tool["name"].as_str().unwrap().to_owned();
    let gmail_guide = google["capability_guides"][mail::CAPABILITY]["guide"]
        .as_str()
        .unwrap()
        .to_owned();
    let modules = [
        ("cerebellum", json!([apple_tool])),
        ("plexus", json!([gmail_tool])),
    ]
    .map(|(provider, tools)| {
        json!({"module_id":provider,"capabilities":{"provides":["call-modes/v1"]},
            "roles":[{"role":"tool_provider","tools":tools}]})
    });
    let assignments =
        [("plexus", "gmail"), ("cerebellum", "apple_mail")].map(|(provider, source)| {
            MailAssignment {
                assignment_id: source.into(),
                agent_id: head.agent.clone(),
                source: source.into(),
                module_id: provider.into(),
                address: "billing@example.com".into(),
                revision: "1".into(),
            }
        });
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        MailCatalog { discovery, gmail },
        "test",
    );
    mail::add_to_plan(
        &mut spec,
        &preflighter,
        &modules,
        head.root(),
        &store.mail_tool_modules(&head.agent).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(build_plan(&spec).unwrap().value, before.value);
    store.refresh_mail_assignments(&assignments, 100).unwrap();
    mail::add_to_plan(
        &mut spec,
        &preflighter,
        &modules,
        head.root(),
        &store.mail_tool_modules(&head.agent).unwrap(),
    )
    .await
    .unwrap();
    let after = build_plan(&spec).unwrap();
    assert_eq!(before.value["tool_items"], after.value["tool_items"]);
    assert_eq!(
        before.value["composition"]["providers"],
        after.value["composition"]["providers"]
    );
    let selection = HeadSelection::from_plan(&after.value).unwrap().unwrap();
    assert_eq!(
        head.render(&spec, model, &input, Some(&selection))
            .as_bytes(),
        text.as_bytes()
    );
    let routes = codemode_scope::catalog_with_head_plan(
        &modules,
        Some(&selection),
        Some(&after.value),
        &prefrontal_core_store::runner_head_typed::PlanRoutes::Protected(None),
    )
    .unwrap();
    assert_eq!(
        routes
            .iter()
            .map(|route| route.tool.as_str())
            .collect::<Vec<_>>(),
        [apple_tool_name.as_str(), gmail_tool_name.as_str()]
    );
    assert!(codemode_scope::catalog_for_parent(&modules, false)
        .unwrap()
        .is_empty());
    assert!(codemode_scope::catalog_for_parent(&modules, true)
        .unwrap()
        .is_empty());
    for (provider, tool) in &selection.mail {
        let guide = mail::guide_manifest(&preflighter, head.root(), provider, tool)
            .await
            .unwrap();
        assert_eq!(
            guide.compose(|tag| tag == mail::CAPABILITY),
            if provider == "cerebellum" {
                apple_guide.as_str()
            } else {
                gmail_guide.as_str()
            }
        );
    }
    for row in assignments {
        let about = MailNoticeAbout {
            assignment_id: row.assignment_id,
            source: row.source,
            address: row.address,
            revision: row.revision,
            count: 1,
            checked_at_ms: 100,
            reference: "ref".into(),
        };
        store
            .submit_mail_notice(&row.module_id, &about, 100)
            .unwrap()
            .unwrap();
    }
    let listing = store.inbox_listing(&head.agent, 101).unwrap();
    let rendered = serde_json::to_string(
        &listing
            .entries
            .iter()
            .map(|entry| &entry.item.notice)
            .collect::<Vec<_>>(),
    )
    .unwrap();
    for (module, tool) in selection.mail {
        assert!(rendered.contains(&format!("tools.{tool}(")), "{rendered}");
        assert!(rendered.contains(&mail::guide_id(&module)), "{rendered}");
    }
}
