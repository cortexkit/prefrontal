//! Providers don't wait for each other, and the plan doesn't show who was first.

use std::sync::Mutex;
use std::time::Duration;

use super::*;

/// Each provider takes its own time for every request, and answers its default
/// catalog and the preset `worker`.
struct Slow {
    seconds: Vec<(&'static str, u64)>,
    refuses: bool,
    requests: Mutex<Vec<(String, &'static str)>>,
    in_flight: Mutex<usize>,
    most_in_flight: Mutex<usize>,
}

impl Slow {
    fn new(seconds: &[(&'static str, u64)]) -> Self {
        Self {
            seconds: seconds.to_vec(),
            refuses: false,
            requests: Mutex::default(),
            in_flight: Mutex::default(),
            most_in_flight: Mutex::default(),
        }
    }

    async fn answer(
        &self,
        module: &str,
        request: &'static str,
        answer: Value,
    ) -> Result<Value, PreflightError> {
        self.requests.lock().unwrap().push((module.into(), request));
        let now = {
            let mut in_flight = self.in_flight.lock().unwrap();
            *in_flight += 1;
            *in_flight
        };
        {
            let mut most = self.most_in_flight.lock().unwrap();
            *most = now.max(*most);
        }
        let (_, seconds) = self
            .seconds
            .iter()
            .find(|(slow, _)| *slow == module)
            .unwrap();
        tokio::time::sleep(Duration::from_secs(*seconds)).await;
        *self.in_flight.lock().unwrap() -= 1;
        if self.refuses {
            return Err(PreflightError::Timeout {
                module: module.into(),
                stage: "role.describe",
                elapsed_ms: 0,
            });
        }
        Ok(answer)
    }
}

impl PreflightPort for Slow {
    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        let description = json!({
            "implementation_version": "test",
            "majors": [{"version": "tool-provider/v1", "stability": "alpha", "ops": ["tool.catalog"]}],
            "tool_capabilities": [WEB_SEARCH],
        });
        Box::pin(self.answer(module, "describe", description))
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        let kind = if request.get("preset").is_some() {
            "preset"
        } else {
            "default"
        };
        let tools = json!({
            "tools": [{"name": format!("{module}_search"), "capabilities": [WEB_SEARCH]}],
        });
        // The default catalog lists the presets, `worker` among them.
        let catalog = super::super::synthetic_role_catalog(tools, &request);
        Box::pin(self.answer(module, kind, catalog))
    }
}

fn modules(names: &[(&'static str, u64)]) -> Vec<Value> {
    names
        .iter()
        .map(|(name, _)| json!({"module_id": name, "capabilities": {"provides": ["tool-provider/v1"]}}))
        .collect()
}

const PROVIDERS: [(&str, u64); 5] = [("a", 5), ("b", 1), ("c", 3), ("d", 2), ("e", 1)];

#[tokio::test(start_paused = true)]
async fn a_slow_provider_does_not_hold_up_the_others_or_change_the_order() {
    let modules = modules(&PROVIDERS);
    let preflighter = Preflighter::new(Default::default(), Slow::new(&PROVIDERS), "machine");
    let started = tokio::time::Instant::now();
    let found: Vec<_> = discover_for_tags(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &Map::new(),
        false,
        &mut Default::default(),
        false,
        &[WEB_SEARCH],
    )
    .await
    .into_iter()
    .map(|provider| provider.unwrap().module)
    .collect();
    assert_eq!(found, ["a", "b", "c", "d", "e"]);
    assert_eq!(
        started.elapsed().as_secs(),
        15,
        "only the slowest provider's three requests"
    );
    let port = preflighter.port_for_tests();
    assert_eq!(*port.most_in_flight.lock().unwrap(), 4);
    let requests = port.requests.lock().unwrap();
    for (name, _) in PROVIDERS {
        let own: Vec<_> = requests
            .iter()
            .filter(|(module, _)| module == name)
            .map(|(_, request)| *request)
            .collect();
        assert_eq!(own, ["describe", "default", "preset"], "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn search_providers_are_asked_side_by_side_and_logged_in_order() {
    let modules = modules(&PROVIDERS);
    let preflighter = Preflighter::new(Default::default(), Slow::new(&PROVIDERS), "machine");
    let started = tokio::time::Instant::now();
    let mut lines = Vec::new();
    let found: Vec<_> = discover_search_with_log(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &[WEB_SEARCH],
        false,
        |line| lines.push(line.to_owned()),
    )
    .await
    .into_iter()
    .map(|provider| provider.module)
    .collect();
    assert_eq!(found, ["a", "b", "c", "d", "e"]);
    assert_eq!(started.elapsed().as_secs(), 15);
    let expected = found.iter().map(|name| {
        format!("[preflight] direct_search_preflight_accepted provider={name} tools=1")
    });
    assert_eq!(lines, expected.collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn the_first_listed_silent_provider_is_named_even_if_another_failed_sooner() {
    let modules = modules(&PROVIDERS);
    let port = Slow {
        refuses: true,
        ..Slow::new(&PROVIDERS)
    };
    let preflighter =
        Preflighter::new(Default::default(), port, "machine").with_required_fetches(true);
    let mut observations = Default::default();
    let answers = discover_for_tags(
        &preflighter,
        &modules,
        Path::new("/repo"),
        "worker",
        &Map::new(),
        false,
        &mut observations,
        false,
        &[WEB_SEARCH],
    )
    .await;
    assert!(answers.iter().all(Result::is_err));
    assert_eq!(observations.len(), 5);
    assert_eq!(
        preflighter.unavailable_provider(),
        Some(("a".to_owned(), "role.describe"))
    );
}
