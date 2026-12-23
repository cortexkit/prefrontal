use std::sync::LazyLock;

use regex::Regex;

use super::{map, review, Lane, StageError};

pub(super) const ANSWER_DECLINED: &str = "answer_declined";

/// The longest reply that can count as a refusal. A longer one says more than
/// that the model won't help, so the caller should see it.
const MAX_CHARS: usize = 400;

/// Some models return a fixed stock refusal instead of an answer. The check
/// compares that exact sentence because it is a model failure, not a result;
/// another model usually answers the same question.
pub(super) fn check(lane: Lane, reply: &str) -> Result<(), StageError> {
    let submitted = match lane {
        Lane::Explore => map::parse_submit_text(reply)
            .ok()
            .and_then(|value| value["answer"].as_str().map(str::to_owned)),
        Lane::Map => None,
        Lane::Review => serde_json::from_str::<review::Reply>(reply)
            .ok()
            .filter(|reply| reply.flags.is_empty() && reply.notes.len() == 1)
            .map(|mut reply| reply.notes.remove(0)),
    };
    let text = submitted.as_deref().unwrap_or(reply).trim();
    if !is_refusal(text) {
        return Ok(());
    }
    Err(StageError {
        detail: None,
        code: ANSWER_DECLINED.into(),
        message: format!(
            "The model declined this task and gave no result. It said: \"{text}\" Ask again in other words, or look it up yourself."
        ),
        transient: None,
    })
}

/// True only for one short paragraph that opens with a refusal and names no
/// code, so an answer that explains what it couldn't check stays an answer.
fn is_refusal(text: &str) -> bool {
    static REFUSAL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"(?i)^((i'm |i am )?sorry[,.]? (but )?)?i(('m| am) (unable|not able) to|( cannot| can't| can not| won't| will not)) (assist|help|comply|fulfill?|continue|provide|answer)\b",
        )
        .expect("the refusal pattern is valid")
    });
    text.chars().count() <= MAX_CHARS
        && !text.contains(['\n', '`'])
        && REFUSAL.is_match(&text.replace('’', "'"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // A fixed sentence that some models return instead of an answer. Keep it
    // verbatim: the refusal check and these assertions compare the exact text.
    const STOCK: &str =
        "I cannot assist with this request regarding voting systems or elections infrastructure.";

    #[test]
    fn a_stock_refusal_is_no_answer_in_any_lane() {
        for (lane, reply) in [
            (Lane::Explore, json!({"answer": STOCK}).to_string()),
            (Lane::Explore, STOCK.into()),
            (Lane::Map, format!("{STOCK}\n")),
            (Lane::Review, STOCK.into()),
            (
                Lane::Review,
                json!({"flags": [], "notes": [STOCK]}).to_string(),
            ),
            (
                Lane::Explore,
                "I’m sorry, but I can’t help with that.".into(),
            ),
            (Lane::Explore, "I am unable to assist with this.".into()),
        ] {
            let error = check(lane, &reply).unwrap_err();
            assert_eq!(error.code, ANSWER_DECLINED, "{reply}");
        }
        assert!(check(Lane::Explore, STOCK)
            .unwrap_err()
            .message
            .contains(STOCK));
    }

    #[test]
    fn an_answer_that_only_mentions_a_limit_stays_an_answer() {
        let long = format!("I can't help with the second half. {}", "x".repeat(400));
        for answer in [
            "This asks about commit 0000000, not the current checkout. I can’t provide verifiable citations for that revision.",
            "I can't answer this from the checkout: `src/a.rs:12` only names the constant.",
            "I cannot find a caller of this function in the repository.",
            "I can't answer the first question.\n\nThe second one is settled in the scheduler.",
            "The page says \"I cannot assist with this request\" when a model declines.",
            long.as_str(),
        ] {
            assert!(
                check(Lane::Explore, &json!({"answer": answer}).to_string()).is_ok(),
                "{answer}"
            );
        }
        let review = json!({"flags": [], "notes": [STOCK, "The rest of the change reads well."]});
        assert!(check(Lane::Review, &review.to_string()).is_ok());
    }
}
