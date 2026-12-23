//! Available-models rendering belongs to core; routing supplies only judgments.
use super::*;
use cortexkit_role_routing::consumer_models::{
    check_consumer_models, ConsumerModelsAnswer, ConsumerModelsRequest,
};

impl LazyRoutingCooldownRecorder {
    pub(super) async fn consumer_models(
        &self,
        consumer: &str,
    ) -> Result<ConsumerModelsAnswer, String> {
        let lease = self.lease().await?;
        let provider = self.v1_provider(&lease).await?;
        if !provider
            .description
            .capabilities
            .iter()
            .any(|group| group == "consumer_models")
        {
            return Err(v1_select_refusal_error(&Refusal::with(
                RefusalCode::RoutingUnavailable,
                "the running routing build doesn't serve route.consumer_models, so core can't list the models this consumer may use",
                &json!({"operation":"route.consumer_models"}),
            )));
        }
        let request = ConsumerModelsRequest::new(consumer);
        let bytes = self
            .send(&lease, "route.consumer_models", json!(request))
            .await
            .map_err(routing_panels::call_error)?;
        let answer = cortexkit_role_routing::wire::read_reply::<ConsumerModelsAnswer>(&bytes)
            .map_err(|e| e.to_string())?;
        check_consumer_models(&request, &answer).map_err(|e| e.to_string())?;
        Ok(answer)
    }
}

pub(super) fn render(
    params: &Value,
    judgments: &ConsumerModelsAnswer,
    snapshot: Option<&fusiform_catalog::Snapshot>,
) -> Result<String, String> {
    let offset = params["offset"].as_u64().unwrap_or(0) as usize;
    let limit = (params["limit"].as_u64().unwrap_or(25) as usize).clamp(1, 100);
    let query = params["query"].as_str().unwrap_or("").to_lowercase();
    let all = params["include"] == "all";
    let available: Vec<String> = params["availableModels"]
        .as_array()
        .map(|v| {
            v.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    struct Row {
        key: String,
        excluded: bool,
        deprecated: bool,
        elo: Option<f64>,
        eq: Option<f64>,
        cost: String,
        context: String,
        vision: &'static str,
    }
    let mut rows = available
        .into_iter()
        .map(|key| {
            let capacity = key.split('/').take(2).collect::<Vec<_>>().join("/");
            let judgment = judgments
                .models
                .iter()
                .find(|row| format!("{}/{}", row.provider, row.model) == capacity);
            let fact = snapshot.and_then(|s| s.entry(&capacity));
            let fact = fact.as_ref();
            Row {
                excluded: judgment.is_some_and(|row| row.excluded),
                deprecated: fact.is_some_and(|row| row["model.status"] == "deprecated"),
                elo: judgment
                    .and_then(|row| row.elo)
                    .filter(|v| v.is_finite() && *v > 0.0),
                eq: judgment.and_then(|row| row.eq),
                cost: if judgment.is_some_and(|row| {
                    row.billing.as_ref().is_some_and(|b| {
                        serde_json::to_value(b).ok() == Some(json!("subscription"))
                    })
                }) {
                    "sub".into()
                } else {
                    fact.and_then(|row| fusiform_catalog::rate(row, "rate.output"))
                        .map(|cost| format!("${cost}/Mtok"))
                        .unwrap_or_else(|| "n/a".into())
                },
                context: format_context(fact.and_then(|row| row["limit.context"].as_f64())),
                vision: match fact.and_then(fusiform_catalog::vision) {
                    Some(true) => "yes",
                    Some(false) => "no",
                    None => "n/a",
                },
                key,
            }
        })
        .collect::<Vec<_>>();
    rows.retain(|row| {
        row.key.to_lowercase().contains(&query)
            && (all || (!row.excluded && !row.deprecated && row.elo.is_some()))
    });
    rows.sort_by(|left, right| match (left.elo, right.elo) {
        (None, None) => left.key.cmp(&right.key),
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (Some(_), None) => std::cmp::Ordering::Less,
        (Some(a), Some(b)) => b.total_cmp(&a).then_with(|| left.key.cmp(&right.key)),
    });
    let recommended = rows
        .iter()
        .find(|row| !row.excluded && !row.deprecated && row.elo.is_some())
        .map(|row| row.key.as_str());
    let count = rows.len();
    let page = rows.iter().skip(offset).take(limit).collect::<Vec<_>>();
    let width = page
        .iter()
        .map(|row| row.key.chars().count())
        .fold(12, usize::max);
    let mut lines = vec![
        format!(
            "{count} model{} available · sub = subscription (no per-token cost)",
            if count == 1 { "" } else { "s" }
        ),
        recommended
            .map(|model| format!("Recommended head (highest Elo): {model}"))
            .unwrap_or_else(|| "Recommended head: none (no Elo data); let the user pick.".into()),
        String::new(),
        format!(
            "{}  ELO   EQ    COST         CTX    VISION",
            pad("MODEL", width)
        ),
    ];
    for row in &page {
        let marker = if Some(row.key.as_str()) == recommended {
            "  ← recommended (highest Elo)"
        } else {
            ""
        };
        let mut reasons = Vec::new();
        if row.excluded {
            reasons.push("excluded by operator");
        }
        if row.deprecated {
            reasons.push("deprecated upstream");
        }
        if row.elo.is_none() {
            reasons.push("no score");
        }
        let reason = if reasons.is_empty() {
            String::new()
        } else {
            format!("  [{}]", reasons.join("; "))
        };
        lines.push(format!(
            "{}  {}  {}  {}  {}  {}{}{}",
            pad(&row.key, width),
            pad(&score(row.elo), 5),
            pad(&score(row.eq), 5),
            pad(&row.cost, 12),
            pad(&row.context, 5),
            row.vision,
            marker,
            reason
        ));
    }
    lines.push(format!(
        "shown {} of {count} · next: offset={}",
        page.len(),
        offset.saturating_add(page.len())
    ));
    Ok(lines.join("\n"))
}

fn pad(value: &str, width: usize) -> String {
    format!(
        "{value}{}",
        " ".repeat(width.saturating_sub(value.chars().count()))
    )
}
fn fixed(value: f64, precision: usize) -> String {
    let factor = 10_f64.powi(precision as i32);
    let rounded = (value * factor).round() / factor;
    format!("{rounded:.precision$}")
}
fn score(value: Option<f64>) -> String {
    match value {
        None => "n/a".into(),
        Some(v) if !v.is_finite() => "n/a".into(),
        Some(v) if v.fract() == 0.0 => v.to_string(),
        Some(v) => fixed(v, 1),
    }
}
fn format_context(tokens: Option<f64>) -> String {
    let Some(tokens) = tokens.filter(|v| *v > 0.0) else {
        return "n/a".into();
    };
    if tokens >= 1_000_000.0 {
        let value = tokens / 1_000_000.0;
        format!(
            "{}M",
            if value.fract() == 0.0 {
                value.to_string()
            } else {
                fixed(value, 1)
            }
        )
    } else if tokens >= 1_000.0 {
        let value = tokens / 1_000.0;
        format!(
            "{}k",
            if value.fract() == 0.0 {
                value.to_string()
            } else {
                fixed(value, 0)
            }
        )
    } else {
        tokens.to_string()
    }
}
