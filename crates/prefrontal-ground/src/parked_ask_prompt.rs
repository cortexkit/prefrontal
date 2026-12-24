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

/// Whether text sent to a worker starts with one of the options its open
/// question offers. It then answers that question, although answers normally go
/// to the question's own id.
pub fn names_option(ask: &Value, text: &str) -> bool {
    let text = text.trim().to_lowercase();
    ask["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|option| option["label"].as_str())
        .map(|label| label.trim().to_lowercase())
        .filter(|label| !label.is_empty())
        .any(|label| {
            text.strip_prefix(&label)
                .is_some_and(|rest| !rest.starts_with(char::is_alphanumeric))
        })
}

/// What a head reads when it sent text to a worker whose question is open.
pub struct OpenQuestion {
    question: String,
    answer_call: String,
}

impl OpenQuestion {
    pub fn new(ask: &Value) -> Self {
        let id = ask["requestID"].as_str().unwrap_or_default();
        let (text, answer) = if ask["answerKind"] == "form" {
            (
                ask["title"].as_str().or(ask["question"].as_str()),
                "answers={…}",
            )
        } else {
            (ask["question"].as_str(), "prompt=\"<your answer>\"")
        };
        Self {
            question: question_preview(text.unwrap_or_default()),
            answer_call: format!("work(action=\"prompt\", id=\"{id}\", {answer})"),
        }
    }

    /// `in_call` says that the worker is still inside the call that asked, so
    /// it can't read a message before that call returns.
    pub fn sent(&self, in_call: bool) -> String {
        let when = if in_call {
            "; it reads it when its question is answered"
        } else {
            ""
        };
        format!(
            "Sent to the worker as a message{when}. The question is still open: {}. If this was the answer, send it with {}.",
            self.question, self.answer_call
        )
    }

    /// The same for a nudge without text, or text that didn't reach the worker.
    pub fn still_open(&self) -> String {
        format!(
            "The worker's question is still open: {}. Answer it with {}.",
            self.question, self.answer_call
        )
    }
}

/// Refuse an answer from a head that hasn't received or read the question yet, or
/// not its current revision. Nothing is recorded or sent then.
pub fn unobserved_question_notice(
    ask: &Value,
    target: &str,
    received_at_ms: i64,
) -> Option<String> {
    let previously_seen = ["noticeDeliveredAtMs", "ownerSeenAtMs"]
        .iter()
        .any(|field| ask[*field].as_i64().is_some_and(|at| at < received_at_ms));
    if previously_seen {
        return None;
    }
    Some(format!(
        "Not taken as an answer: ask {}: you haven't seen this question yet, so nothing was recorded. Read it with work(action=\"show\", id=\"{target}\"), then send your answer again. Its question: {}.",
        ask["requestID"].as_str().unwrap_or_default(),
        question_preview(ask["question"].as_str().unwrap_or_default()),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_needs_prior_observation() {
        let ask = json!({"requestID": "ask_test", "question": "Which plan?"});
        let refusal = unobserved_question_notice(&ask, "wi_item", 100).unwrap();
        assert_eq!(refusal, "Not taken as an answer: ask ask_test: you haven't seen this question yet, so nothing was recorded. Read it with work(action=\"show\", id=\"wi_item\"), then send your answer again. Its question: \"Which plan?\".");
        for field in ["noticeDeliveredAtMs", "ownerSeenAtMs"] {
            for (at, accepted) in [(99, true), (100, false), (101, false)] {
                let mut observed = ask.clone();
                observed[field] = json!(at);
                assert_eq!(
                    unobserved_question_notice(&observed, "wi_item", 100).is_none(),
                    accepted,
                    "{field}={at}",
                );
            }
        }
    }

    #[test]
    fn only_text_that_starts_with_a_whole_option_names_it() {
        let ask = json!({"options": [{"label": "Plan A"}, {"label": "No"}, {"label": " "}]});
        for text in ["plan a", " Plan A, with details", "No: not yet"] {
            assert!(names_option(&ask, text), "{text}");
        }
        for text in ["", "Not yet, still reading", "Plan Alpha", "Take plan A"] {
            assert!(!names_option(&ask, text), "{text}");
        }
        assert!(!names_option(&json!({}), "yes"));
    }

    #[test]
    fn an_open_question_names_its_own_id_for_the_answer() {
        let ask = json!({"requestID": "ask_tool_1", "question": "Which plan?"});
        let open = OpenQuestion::new(&ask);
        assert_eq!(open.sent(true), "Sent to the worker as a message; it reads it when its question is answered. The question is still open: \"Which plan?\". If this was the answer, send it with work(action=\"prompt\", id=\"ask_tool_1\", prompt=\"<your answer>\").");
        assert_eq!(open.sent(false), "Sent to the worker as a message. The question is still open: \"Which plan?\". If this was the answer, send it with work(action=\"prompt\", id=\"ask_tool_1\", prompt=\"<your answer>\").");
        let form = json!({"requestID": "ask_tool_2", "question": "long form text", "title": "Setup", "answerKind": "form"});
        assert_eq!(OpenQuestion::new(&form).still_open(), "The worker's question is still open: \"Setup\". Answer it with work(action=\"prompt\", id=\"ask_tool_2\", answers={…}).");
    }
}
