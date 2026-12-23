//! What a provider's own words say about a refusal.
//!
//! The text is cut into clauses of lower-case words, so that `rate_limit`, `Rate-Limit`,
//! `RateLimit` and `rate limit` are the same two words. [`RULES`] then looks for a few
//! words that stand together in one clause. Each rule carries a refusal that no other rule
//! recognises; a rule whose example is recognised without it can go.

/// The kind of wall a provider's text describes, strongest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    /// The account has no money or credit left. Waiting doesn't help.
    Billing,
    /// A plan's usage is spent until its window ends.
    Quota,
    /// Too many requests for the moment.
    RateLimit,
    /// The provider itself is busy or down.
    Overload,
}

/// Read the refusal out of an error text (any letter case, possibly several lines,
/// possibly a provider's JSON). `None` when the text names no such wall.
pub(super) fn read(text: &str) -> Option<Refusal> {
    strongest(RULES, text)
}

struct Rule {
    refusal: Refusal,
    words: Words,
    /// A refusal, or the part of one, that only this rule recognises. A test holds every
    /// rule to it.
    #[cfg_attr(not(test), allow(dead_code))]
    example: &'static str,
}

/// The words a rule looks for. Each string is a phrase: words that follow each other
/// directly. `a|b` stands for either word, and `#` for any number.
enum Words {
    /// All phrases, in any order, in one clause.
    InOneClause(&'static [&'static str]),
    /// All phrases, anywhere in the text.
    InText(&'static [&'static str]),
    /// The phrase and nothing else.
    WholeText(&'static str),
}

use Words::{InOneClause, InText, WholeText};

/// How providers say that a limit has taken effect. Naming a limit isn't enough: a text can
/// offer a higher one or explain what it is for.
const IN_EFFECT: &str = "reached|hit|exceeded|exhausted|blocked";

/// The billing rules ask for credit that is missing. A spent plan often comes with an offer
/// to buy credit or to use a balance, and that offer must not turn it into a billing wall.
const RULES: &[Rule] = &[
    Rule {
        refusal: Refusal::Billing,
        words: InOneClause(&["credit balance", "low|exhausted"]),
        example: r#"400: {"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits."}}"#,
    },
    Rule {
        refusal: Refusal::Billing,
        words: InOneClause(&["no credits"]),
        example: "You have no credits remaining. Add credits to continue using the API at https://example.com/billing",
    },
    Rule {
        refusal: Refusal::Billing,
        words: InOneClause(&["out of credits"]),
        example: "You have run out of credits or need a Grok subscription. Add credits at https://example.com or upgrade at https://example.com.",
    },
    Rule {
        refusal: Refusal::Billing,
        words: InOneClause(&["insufficient credit|credits|balance"]),
        example: "insufficient credits",
    },
    Rule {
        refusal: Refusal::Billing,
        words: InOneClause(&["spending limit", IN_EFFECT]),
        example: "personal-team-blocked:spending-limit",
    },
    Rule {
        refusal: Refusal::Billing,
        words: InOneClause(&["billing hard limit"]),
        example: "billing_hard_limit_reached",
    },
    Rule {
        refusal: Refusal::Billing,
        words: InOneClause(&["billing exhausted"]),
        example: "billing_exhausted",
    },
    Rule {
        refusal: Refusal::Billing,
        words: InOneClause(&["payment required"]),
        example: "Payment Required",
    },
    Rule {
        refusal: Refusal::Billing,
        words: InOneClause(&["402"]),
        example: "HTTP 402",
    },
    Rule {
        refusal: Refusal::Quota,
        words: InOneClause(&["usage limit", IN_EFFECT]),
        example: "you (robin-example) have reached your session usage limit, upgrade for higher limits: https://example.com/upgrade or add usage credits: https://example.com/settings",
    },
    Rule {
        refusal: Refusal::Quota,
        words: InOneClause(&["account limit", IN_EFFECT]),
        example: "account_limit_exhausted",
    },
    Rule {
        refusal: Refusal::Quota,
        words: InOneClause(&["quota", IN_EFFECT]),
        example: r#"429: {"error":{"message":"Your token-plan 1-week quota has been exhausted."}}"#,
    },
    Rule {
        refusal: Refusal::Quota,
        words: InOneClause(&["quota", "reset|resets"]),
        example: "All 2 account(s) rate-limited for gemini. Quota resets in 3h 12m. Add more accounts or wait and retry.",
    },
    // OpenAI's code for a plan or budget that is used up.
    Rule {
        refusal: Refusal::Quota,
        words: InOneClause(&["insufficient quota"]),
        example: r#"429: {"error":{"code":"insufficient_quota"}}"#,
    },
    // Google sends this status for short bursts too; the word quota beside it, often in
    // another field, tells the two apart.
    Rule {
        refusal: Refusal::Quota,
        words: InText(&["resource exhausted", "quota"]),
        example: r#"429: {"error":{"message":"Resource has been exhausted (e.g. check quota).","status":"RESOURCE_EXHAUSTED"}}"#,
    },
    // When a runner reports a spent quota as an error code such as `quota_exhausted`, core
    // builds the text itself, and this one word is all of it.
    Rule {
        refusal: Refusal::Quota,
        words: WholeText("quota"),
        example: "quota",
    },
    Rule {
        refusal: Refusal::RateLimit,
        words: InOneClause(&["rate limit|limited"]),
        example: "This request would exceed your account's rate limit. Please try again later.",
    },
    Rule {
        refusal: Refusal::RateLimit,
        words: InOneClause(&["429"]),
        example: "Responses websocket attempt failed (HttpError 429)",
    },
    Rule {
        refusal: Refusal::RateLimit,
        words: InOneClause(&["too many requests"]),
        example: "Too Many Requests",
    },
    // The number makes it the header's value: "retry after closing the file" is advice.
    Rule {
        refusal: Refusal::RateLimit,
        words: InOneClause(&["retry after #"]),
        example: "Retry-After: 30",
    },
    Rule {
        refusal: Refusal::RateLimit,
        words: InOneClause(&["resource exhausted"]),
        example: "RESOURCE_EXHAUSTED",
    },
    Rule {
        refusal: Refusal::Overload,
        words: InOneClause(&["at capacity"]),
        example: "The model is currently at capacity due to high demand. Please try again in a few minutes, or use a higher service tier for priority processing",
    },
    Rule {
        refusal: Refusal::Overload,
        words: InOneClause(&["overloaded"]),
        example: "provider code server_is_overloaded; Responses websocket attempt failed (ProviderError)",
    },
    Rule {
        refusal: Refusal::Overload,
        words: InOneClause(&["502|503|504|529"]),
        example: "HTTP 529",
    },
    Rule {
        refusal: Refusal::Overload,
        words: InOneClause(&["bad gateway"]),
        example: "Bad Gateway",
    },
    Rule {
        refusal: Refusal::Overload,
        words: InOneClause(&["service unavailable"]),
        example: "Service Unavailable",
    },
    Rule {
        refusal: Refusal::Overload,
        words: InOneClause(&["temporarily unavailable"]),
        example: "Service temporarily unavailable. The model's availability is currently degraded.",
    },
    Rule {
        refusal: Refusal::Overload,
        words: InOneClause(&["gateway timeout"]),
        example: "Gateway Timeout",
    },
    Rule {
        refusal: Refusal::Overload,
        words: InOneClause(&["internal server error"]),
        example: "internal_server_error",
    },
];

/// The strongest refusal that any of these rules finds in the text.
fn strongest<'a>(rules: impl IntoIterator<Item = &'a Rule>, text: &str) -> Option<Refusal> {
    let clauses = clauses(text);
    let found: Vec<Refusal> = rules
        .into_iter()
        .filter(|rule| rule.words.occur_in(&clauses))
        .map(|rule| rule.refusal)
        .collect();
    [
        Refusal::Billing,
        Refusal::Quota,
        Refusal::RateLimit,
        Refusal::Overload,
    ]
    .into_iter()
    .find(|refusal| found.contains(refusal))
}

/// The words between two sentence ends, commas or JSON fields.
type Clause = Vec<String>;

impl Words {
    fn occur_in(&self, clauses: &[Clause]) -> bool {
        match self {
            InOneClause(phrases) => clauses
                .iter()
                .any(|clause| phrases.iter().all(|phrase| has_phrase(clause, phrase))),
            InText(phrases) => phrases
                .iter()
                .all(|phrase| clauses.iter().any(|clause| has_phrase(clause, phrase))),
            WholeText(phrase) => {
                matches!(clauses, [clause] if clause.len() == phrase.split(' ').count()
                    && has_phrase(clause, phrase))
            }
        }
    }
}

fn has_phrase(clause: &Clause, phrase: &str) -> bool {
    let phrase: Vec<&str> = phrase.split(' ').collect();
    clause.windows(phrase.len()).any(|words| {
        words
            .iter()
            .zip(&phrase)
            .all(|(word, wanted)| is_word(word, wanted))
    })
}

fn is_word(word: &str, wanted: &str) -> bool {
    wanted.split('|').any(|wanted| match wanted {
        "#" => word.starts_with(|first: char| first.is_ascii_digit()),
        _ => word == wanted,
    })
}

/// Cut a text into clauses of lower-case words. A number keeps its decimal point and its
/// thousands separators, so that no part of `90,429` or `1.503` looks like an HTTP status.
fn clauses(text: &str) -> Vec<Clause> {
    let mut clauses = vec![Clause::new()];
    let mut word = String::new();
    let mut previous = ' ';
    let mut rest = text.chars().peekable();
    while let Some(c) = rest.next() {
        let next = rest.peek().copied();
        let in_number = matches!(c, '.' | ',')
            && previous.is_ascii_digit()
            && next.is_some_and(|next| next.is_ascii_digit());
        // `TooManyRequests` is three words.
        let new_word = c.is_uppercase() && previous.is_lowercase();
        if new_word || !(c.is_alphanumeric() || in_number) {
            end_word(&mut word, &mut clauses);
        }
        if c.is_alphanumeric() || in_number {
            word.extend(c.to_lowercase());
        } else if c == '\\' {
            // JSON inside JSON spells a line break as `\n`, behind one more backslash per
            // level. The letter belongs to the escape, not to the word after it.
            while rest.next_if_eq(&'\\').is_some() {}
            if rest.next_if(|c| matches!(c, 'n' | 'r' | 't')) == Some('n') {
                clauses.push(Clause::new());
            }
        } else if ends_clause(c, next) {
            clauses.push(Clause::new());
        }
        previous = c;
    }
    end_word(&mut word, &mut clauses);
    clauses.retain(|clause| !clause.is_empty());
    clauses
}

fn end_word(word: &mut String, clauses: &mut [Clause]) {
    if let (false, Some(clause)) = (word.is_empty(), clauses.last_mut()) {
        clause.push(std::mem::take(word));
    }
}

fn ends_clause(c: char, next: Option<char>) -> bool {
    match c {
        // The dots inside `example.com` don't end a sentence.
        '.' => !next.is_some_and(char::is_alphanumeric),
        _ => matches!(c, '\n' | ',' | ';' | '!' | '?' | '{' | '}'),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Refusal::{Billing, Overload, Quota, RateLimit};

    #[track_caller]
    fn all_read(expected: Option<Refusal>, texts: &[&str]) {
        for text in texts {
            assert_eq!(read(text), expected, "{text}");
        }
    }

    #[test]
    fn every_rule_recognises_its_example_and_is_needed_for_it() {
        for (index, rule) in RULES.iter().enumerate() {
            let example = rule.example;
            assert_eq!(read(example), Some(rule.refusal), "{example}");
            let others = RULES
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != index)
                .map(|(_, rule)| rule);
            assert_ne!(
                strongest(others, example),
                Some(rule.refusal),
                "another rule already recognises: {example}"
            );
        }
    }

    #[test]
    fn an_account_without_money_is_a_billing_wall() {
        all_read(
            Some(Billing),
            &[
                r#"400: {"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits."}}"#,
                "You have no credits remaining. Add credits to continue using the API at https://example.com/billing",
                "credit_balance_exhausted",
                "personal-team-blocked:spending-limit: You have run out of credits or need a Grok subscription. Add credits at https://example.com or upgrade at https://example.com.",
                "billing_exhausted",
                "billing_hard_limit_reached",
                "402: {}",
                "402 Payment Required",
                "insufficient credits",
                "Insufficient Balance",
            ],
        );
    }

    #[test]
    fn a_spent_plan_is_a_quota_wall() {
        all_read(
            Some(Quota),
            &[
                r#"429: {"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"example","resets_at":1790000000,"resets_in_seconds":417000}}"#,
                r#"429: {"error":{"message":"Your token-plan 1-week quota has been exhausted. The quota will reset at 08-23 06:02:00 UTC."}}"#,
                "All 2 account(s) rate-limited for gemini. Quota resets in 3h 12m. Add more accounts or wait and retry.",
                "insufficient_quota",
                r#"{"error":{"code":429,"message":"Check your quota.","status":"RESOURCE_EXHAUSTED"}}"#,
                "account_limit_exhausted",
                "weekly usage limit exhausted",
            ],
        );
    }

    #[test]
    fn a_spent_plan_stays_a_quota_wall_when_credit_is_offered() {
        all_read(
            Some(Quota),
            &[
                "you (robin-example) have reached your session usage limit, upgrade for higher limits: https://example.com/upgrade or add usage credits: https://example.com/settings",
                "you (robin-example) have reached your monthly usage limit, upgrade for higher limits: https://example.com/upgrade or add usage credits: https://example.com/settings",
                "You've reached your 5-hour usage limit. Your quota will reset when the current 5-hour window ends. To continue now, purchase extra usage or upgrade your plan: https://example.com",
                "AI_APICallError: 5-hour usage limit reached. Resets in 3hr 12min. To continue using this model now, enable usage from your available balance",
            ],
        );
    }

    #[test]
    fn too_many_requests_are_a_rate_limit() {
        all_read(
            Some(RateLimit),
            &[
                r#"429: {"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your account's rate limit. Please try again later."}}"#,
                "Responses websocket attempt failed (HttpError 429); code=turn_rate_limit_exceeded type=rate_limit_error; message omitted",
                "429 Too Many Requests",
                "Retry-After: 30",
                r#"{"headers":{"retry-after":"1.5"}}"#,
                "rate_limit_exceeded",
                "RESOURCE_EXHAUSTED",
            ],
        );
    }

    #[test]
    fn a_busy_or_failing_provider_is_an_overload() {
        all_read(
            Some(Overload),
            &[
                "The model is currently at capacity due to high demand. Please try again in a few minutes, or use a higher service tier for priority processing",
                "provider code server_is_overloaded; Responses websocket attempt failed (ProviderError)",
                r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
                "HTTP 502",
                "HTTP 503",
                "HTTP 504",
                "upstream answered 529",
                "Bad Gateway",
                "Service Unavailable",
                "Service temporarily unavailable. The model's availability is currently degraded.",
                "Gateway Timeout",
                "internal_server_error",
            ],
        );
    }

    #[test]
    fn other_errors_are_no_wall() {
        all_read(
            None,
            &[
                "",
                "just a normal error",
                "completed cleanly",
                "context length limit exceeded",
                "output token limit reached",
                "max_tokens limit",
                "file size limit",
                "upstream connect error or disconnect/reset before headers",
                "The lock is held; retry after closing the file",
            ],
        );
    }

    #[test]
    fn a_status_counts_only_as_a_number_of_its_own() {
        all_read(
            None,
            &[
                "request id 90529113 rejected",
                "prompt has 205,504 tokens",
                "took 1.503 seconds",
                "chunk 429a is missing",
            ],
        );
        all_read(Some(RateLimit), &["status 429.", "(429)", "status=429,"]);
    }

    #[test]
    fn when_several_refusals_are_named_the_strongest_wins() {
        for (text, expected) in [
            ("429: rate limited; insufficient credits", Billing),
            ("insufficient credits; 429: rate limited", Billing),
            (
                "402: {\"error\":{\"code\":\"insufficient_quota\"}}",
                Billing,
            ),
            ("503, rate limited, quota exhausted", Quota),
            ("503 Service Unavailable, rate limited", RateLimit),
        ] {
            assert_eq!(read(text), Some(expected), "{text}");
        }
    }

    #[test]
    fn words_that_belong_to_different_statements_are_not_joined() {
        all_read(
            None,
            &[
                "Token limit reached. See your usage. Limit the input",
                "Context size exceeded; see the quota page",
                r#"{"used":"spending limit","state":"file size exceeded"}"#,
            ],
        );
    }

    #[test]
    fn letter_case_and_the_spelling_of_a_code_do_not_matter() {
        for rule in RULES {
            for text in [rule.example.to_uppercase(), rule.example.to_lowercase()] {
                assert_eq!(read(&text), Some(rule.refusal), "{text}");
            }
        }
        all_read(
            Some(RateLimit),
            &[
                "rate_limit",
                "rate-limited",
                "Rate limit",
                "RateLimitError",
                "TooManyRequests",
            ],
        );
    }

    /// Runners put a provider's JSON into a string of their own JSON, sometimes twice.
    #[test]
    fn json_escaped_inside_json_reads_like_the_original() {
        for rule in RULES {
            // This rule wants its word to be the whole text, so it can't be inside JSON.
            if matches!(rule.words, WholeText(_)) {
                continue;
            }
            let mut text = format!("provider said\n{}\n", rule.example);
            for _ in 0..3 {
                text = serde_json::json!({ "message": text }).to_string();
                assert_eq!(read(&text), Some(rule.refusal), "{text}");
            }
        }
    }

    #[test]
    fn a_text_that_only_mentions_a_quota_is_no_quota_wall() {
        all_read(Some(Quota), &["quota", " Quota\n"]);
        all_read(None, &["could not load the quota page"]);
    }
}
