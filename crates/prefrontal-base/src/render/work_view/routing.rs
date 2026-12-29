use serde_json::{Map, Value};

fn requirement(execution: &Value, metric: &str) -> Option<f64> {
    execution
        .get("routing")?
        .get("requirements")?
        .get(metric)?
        .as_f64()
}

fn demand(execution: &Value, metric: &str) -> String {
    requirement(execution, metric).map_or_else(|| "unknown".into(), |value| value.to_string())
}

fn model(execution: &Value, with_provider: bool) -> Option<String> {
    let model = execution
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    let model = if with_provider {
        model
    } else {
        model.split_once('/').map_or(model, |(_, model)| model)
    };
    Some(
        match execution
            .get("variant")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            Some(variant) => format!("{model}:{variant}"),
            None => model.into(),
        },
    )
}

pub(super) fn show_line(execution: &Value, first: Option<&Value>) -> String {
    let selected = model(execution, true);
    let has_selection = selected.is_some() || execution["routingDecision"].is_object();
    let mut segments: Vec<_> = ["iq", "eq"]
        .into_iter()
        .filter_map(|metric| {
            requirement(execution, metric).map(|value| format!("{metric} {value}"))
        })
        .chain(selected)
        .collect();
    if has_selection
        && execution
            .pointer("/routing/modelPin")
            .or_else(|| execution.get("modelPin"))
            .and_then(Value::as_str)
            .is_some_and(|pin| !pin.is_empty())
    {
        segments.push("pinned".into());
    } else {
        let adequate = execution
            .pointer("/routingDecision/alsoAdequate")
            .and_then(Value::as_array)
            .and_then(|routes| routes.iter().map(Value::as_str).collect::<Option<Vec<_>>>());
        if let Some(routes) = adequate.filter(|routes| !routes.is_empty()) {
            segments.push(format!(
                "also adequate: {}",
                routes.into_iter().take(4).collect::<Vec<_>>().join(", ")
            ));
        }
    }
    // Routing records the revision as "sha256:<hex>"; show the first eight hex digits.
    if let Some(policy) = execution
        .pointer("/routingDecision/policyRevision")
        .and_then(Value::as_str)
        .map(|hash| hash.strip_prefix("sha256:").unwrap_or(hash))
        .filter(|hash| hash.len() >= 8 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .map(|hash| &hash[..8])
    {
        segments.push(format!("policy {policy}"));
    }
    if let Some(first) = first.filter(|first| {
        ["iq", "eq"].iter().any(|metric| {
            requirement(first, metric)
                .zip(requirement(execution, metric))
                .is_some_and(|(a, b)| a != b)
        })
    }) {
        let mut previous = ["iq", "eq"].into_iter().filter_map(|metric| {
            requirement(first, metric).map(|value| format!("{metric} {value}"))
        });
        if let Some(segment) = previous.next() {
            segments.push(format!("first launch {segment}"));
            segments.extend(previous);
        }
    }
    if segments.is_empty() {
        String::new()
    } else {
        format!("routing: {}", segments.join(" · "))
    }
}

/// A row with no execution yet (an undispatched slice) gets no suffix: there is
/// no launch to describe, and "unknown" on every pending row is noise.
pub(super) fn list_suffix(execution: Option<&Value>) -> String {
    let Some(execution) = execution else {
        return String::new();
    };
    if let Some(queue) = queue_line(execution) {
        return format!(" · {queue}");
    }
    format!(
        " · iq {} · {}",
        demand(execution, "iq"),
        model(execution, false).unwrap_or_else(|| "unknown".into())
    )
}

pub(super) fn queue_line(execution: &Value) -> Option<String> {
    let queue = execution.get("queue")?;
    let since = chrono::DateTime::from_timestamp_millis(queue.get("since")?.as_i64()?)?;
    let owner = queue
        .get("owner")
        .and_then(Value::as_str)
        .map(|owner| format!("; owner {owner}"))
        .unwrap_or_default();
    let mut line = format!("queued since {}Z", since.format("%H:%M"));
    if let Some(model) = queue["model"].as_str().filter(|model| !model.is_empty()) {
        if let Some(position) = queue["position"].as_u64() {
            line.push_str(&format!(" on {model}, position {position}"));
        }
    }
    line.push_str("; no session yet");
    line.push_str(&owner);
    if let Some(reason) = queue["reason"].as_str() {
        let plans = queue["paidPlans"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>();
        let why = prefrontal_runners::routing_cooldown::launch_wait_sentence(reason, &plans);
        line.push_str(&format!(". {why}"));
    }
    if let Some(next) = queue["nextTryAt"]
        .as_i64()
        .and_then(chrono::DateTime::from_timestamp_millis)
    {
        line.push_str(&format!(
            " Next try at {}.",
            next.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        ));
    }
    Some(line)
}

pub(super) fn latest(row: &Map<String, Value>) -> Option<&Value> {
    row.get("newestExecution")
        .filter(|execution| execution.is_object())
        .or_else(|| {
            row.get("executions")
                .and_then(Value::as_array)
                .and_then(|executions| executions.last())
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn execution() -> Value {
        json!({"model":"openai/gpt-6.1-sol", "variant":"xhigh",
            "routing":{"requirements":{"iq":80,"eq":0}},
            "routingDecision":{"policyRevision":"sha256:6a269828abcdef0123456789", "alsoAdequate":[
                "opencode-go/deepseek-v4.1-flash", "anthropic/claude-opus-5-5"]}})
    }

    #[test]
    fn show_routing_names_demand_model_alternatives_and_policy() {
        assert_eq!(show_line(&execution(), None), "routing: iq 80 · eq 0 · openai/gpt-6.1-sol:xhigh · also adequate: opencode-go/deepseek-v4.1-flash, anthropic/claude-opus-5-5 · policy 6a269828");
    }

    #[test]
    fn show_routing_caps_alternatives_in_recorded_order() {
        let mut execution = execution();
        execution["routingDecision"]["alsoAdequate"] = json!(["p/b:v", "p/c", "p/d", "p/e", "p/f"]);
        assert_eq!(show_line(&execution, None), "routing: iq 80 · eq 0 · openai/gpt-6.1-sol:xhigh · also adequate: p/b:v, p/c, p/d, p/e · policy 6a269828");
    }

    #[test]
    fn show_routing_pinned_replaces_alternatives() {
        let mut execution = execution();
        execution["routing"]["modelPin"] = json!("openai/gpt-6.1-sol:xhigh");
        assert_eq!(
            show_line(&execution, None),
            "routing: iq 80 · eq 0 · openai/gpt-6.1-sol:xhigh · pinned · policy 6a269828"
        );
    }

    #[test]
    fn show_routing_empty_shortlist_and_no_variant_omit_segments() {
        let mut execution = execution();
        execution.as_object_mut().unwrap().remove("variant");
        execution["routingDecision"]["alsoAdequate"] = json!([]);
        assert_eq!(
            show_line(&execution, None),
            "routing: iq 80 · eq 0 · openai/gpt-6.1-sol · policy 6a269828"
        );
    }

    #[test]
    fn show_routing_omits_missing_facts_instead_of_guessing() {
        assert_eq!(show_line(&json!({}), None), "");
        let mut execution = execution();
        execution["routing"]["requirements"]
            .as_object_mut()
            .unwrap()
            .remove("eq");
        execution["routingDecision"] = json!({"policyRevision":"not-a-hash"});
        assert_eq!(
            show_line(&execution, None),
            "routing: iq 80 · openai/gpt-6.1-sol:xhigh"
        );
    }

    #[test]
    fn show_routing_retry_compares_first_launch_not_previous_attempt() {
        let mut first = execution();
        first["routing"]["requirements"]["iq"] = json!(70);
        let retry = execution();
        assert_eq!(show_line(&retry, Some(&first)), "routing: iq 80 · eq 0 · openai/gpt-6.1-sol:xhigh · also adequate: opencode-go/deepseek-v4.1-flash, anthropic/claude-opus-5-5 · policy 6a269828 · first launch iq 70 · eq 0");
        assert_eq!(show_line(&retry, Some(&retry)), show_line(&retry, None));
        assert_eq!(show_line(&retry, Some(&json!({}))), show_line(&retry, None));
        first["routing"]["requirements"] = json!({"iq":80,"eq":40});
        assert!(show_line(&retry, Some(&first)).ends_with(" · first launch iq 80 · eq 40"));
    }

    #[test]
    fn show_header_emits_one_routing_line_per_execution() {
        let mut first = execution();
        first["routing"]["requirements"]["iq"] = json!(70);
        let value = json!({"item":{"id":"wi","title":"Routing","status":"open"}, "executions":[first, execution(), execution()]});
        let text = super::super::show_header::render(&value, 0, false);
        let lines = text
            .lines()
            .filter(|line| line.starts_with("routing:"))
            .collect::<Vec<_>>();
        assert_eq!(lines.len(), 3, "{text}");
        assert!(!lines[0].contains("first launch"));
        assert!(lines[1].ends_with("first launch iq 70 · eq 0"));
        assert!(lines[2].ends_with("first launch iq 70 · eq 0"));
    }

    #[test]
    fn list_routing_uses_latest_execution_and_model_without_provider() {
        let row = json!({"executions":[{"routing":{"requirements":{"iq":70}},"model":"p/old"}, execution()]});
        assert_eq!(
            list_suffix(latest(row.as_object().unwrap())),
            " · iq 80 · gpt-6.1-sol:xhigh"
        );
        assert_eq!(list_suffix(None), "");
        assert_eq!(list_suffix(Some(&json!({}))), " · iq unknown · unknown");
        assert_eq!(
            list_suffix(Some(
                &json!({"routing":{"requirements":{"iq":0}},"model":"p/plain"})
            )),
            " · iq 0 · plain"
        );
    }

    #[test]
    fn scoped_lists_and_campaign_rows_append_latest_routing() {
        let item = json!({"id":"wi", "status":"open", "title":"Routing"});
        for value in [
            json!({"items":[{"workItem":item, "newestExecution":execution()}]}),
            json!({"standaloneLeaves":[{"item":item, "executions":[{},execution()]}]}),
            json!({"epics":[{"item":item,"newestExecution":execution()}]}),
            json!({"campaign":{"id":"ct","phase":"dispatch","round":1}, "rows":[{"id":"wi","status":"open","newestExecution":execution()}]}),
        ] {
            let text = super::super::render_scoped_list(value.as_object().unwrap(), 0);
            assert!(
                text.lines()
                    .any(|line| line.starts_with("wi")
                        && line.ends_with(" · iq 80 · gpt-6.1-sol:xhigh")),
                "{text}"
            );
        }
    }
}
