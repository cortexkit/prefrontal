//! Distinguish an answer to a parked question from unrelated steering text.

use serde_json::{json, Value};

/// Questions can carry large reports or code, so use a short preview to identify the question.
pub fn question_preview(question: &str) -> String {
    let line = question.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut clipped = line.chars().take(160).collect::<String>();
    if line.chars().count() > 160 {
        clipped.push('…');
    }
    json!(clipped).to_string()
}

/// An option names the decision explicitly. Other text is an answer only if
/// the sender had already received or read the question before sending that text.
pub fn unseen_question_notice(
    ask: &Value,
    target: &str,
    text: &str,
    received_at_ms: i64,
) -> Option<String> {
    let labels = ask["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|option| option["label"].as_str())
        .map(str::trim)
        .filter(|label| !label.is_empty())
        .collect::<Vec<_>>();
    let names_option = labels
        .iter()
        .any(|label| text.to_lowercase().starts_with(&label.to_lowercase()));
    if names_option {
        return None;
    }
    unobserved_notice(
        ask,
        target,
        received_at_ms,
        &labels,
        "this text went to the worker as a steer",
    )
}

/// Require prior observation even when a prompt starts with an offered option. A campaign
/// ask has no worker to steer, so the refusal says nothing was recorded.
pub fn unobserved_campaign_question_notice(
    ask: &Value,
    target: &str,
    received_at_ms: i64,
) -> Option<String> {
    unobserved_notice(ask, target, received_at_ms, &[], "nothing was recorded")
}

fn unobserved_notice(
    ask: &Value,
    target: &str,
    received_at_ms: i64,
    labels: &[&str],
    outcome: &str,
) -> Option<String> {
    let previously_seen = ["noticeDeliveredAtMs", "ownerSeenAtMs"]
        .iter()
        .any(|field| ask[*field].as_i64().is_some_and(|at| at < received_at_ms));
    if previously_seen {
        return None;
    }
    let options = if labels.is_empty() {
        String::new()
    } else {
        format!(
            ", or send one of its options verbatim now: {}",
            labels
                .iter()
                .map(|label| json!(label).to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    Some(format!(
        "Not taken as an answer: ask {}: you haven't seen this question yet, so {outcome}. Read it with work(action=\"show\", id=\"{target}\"), then send your answer again{options}. Its question: {}.",
        ask["requestID"].as_str().unwrap_or_default(),
        question_preview(ask["question"].as_str().unwrap_or_default()),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parked_ask_prompt_requires_prior_observation_or_option() {
        let ask = json!({"requestID": "ask_test", "question": "Which plan?"});
        let refusal = unseen_question_notice(&ask, "wi_item", "my plan", 100).unwrap();
        assert_eq!(refusal, "Not taken as an answer: ask ask_test: you haven't seen this question yet, so this text went to the worker as a steer. Read it with work(action=\"show\", id=\"wi_item\"), then send your answer again. Its question: \"Which plan?\".");
        for field in ["noticeDeliveredAtMs", "ownerSeenAtMs"] {
            for (at, accepted) in [(99, true), (100, false), (101, false)] {
                let mut observed = ask.clone();
                observed[field] = json!(at);
                assert_eq!(
                    unseen_question_notice(&observed, "wi_item", "my plan", 100).is_none(),
                    accepted,
                    "{field}={at}",
                );
            }
        }
        let mut options = ask;
        options["options"] = json!([{"label": "Plan A"}, {"label": "Plan B"}]);
        assert!(unseen_question_notice(&options, "wi_item", "plan a, with details", 100).is_none());
        assert!(
            unseen_question_notice(&options, "wi_item", "another plan", 100)
                .unwrap()
                .contains(", or send one of its options verbatim now: \"Plan A\", \"Plan B\".")
        );
    }
}
