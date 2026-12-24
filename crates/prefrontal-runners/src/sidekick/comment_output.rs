//! Inferred output-budget metadata retained in sidekick diagnostic traces.
//! These guesses never limit the findings included in a review reply.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutputBudget {
    pub words: Option<usize>,
    pub tokens: Option<usize>,
    pub findings: Option<usize>,
    #[serde(default)]
    pub brief: bool,
    #[serde(default)]
    pub no_enumeration: bool,
}

/// Infer output-budget metadata from request text for the diagnostic trace.
/// A "brief" / "no enumeration" style defaults to 150 words when neither a
/// word nor token ceiling is given.
pub fn parse_budget(request: &str) -> Option<OutputBudget> {
    let normalized = request
        .to_lowercase()
        .replace("<=", " ≤ ")
        .replace('≤', " ≤ ")
        .replace(',', "")
        .replace('-', " ");
    let normalized = normalized
        .split_whitespace()
        .map(|term| {
            for qualifier in ["under", "maximum", "max"] {
                if let Some(number) = term
                    .strip_prefix(qualifier)
                    .filter(|number| number.parse::<usize>().is_ok())
                {
                    return format!("{qualifier} {number}");
                }
            }
            term.to_string()
        })
        .collect::<Vec<_>>()
        .join(" ");
    let terms = normalized.split_whitespace().collect::<Vec<_>>();
    let mut budget = OutputBudget::default();
    for (i, term) in terms.iter().enumerate() {
        let numbers = [
            "zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten",
        ];
        let Some(mut number) = term
            .parse::<usize>()
            .ok()
            .or_else(|| numbers.iter().position(|word| word == term))
        else {
            continue;
        };
        let mut unit_index = i + 1;
        while terms
            .get(unit_index)
            .is_some_and(|word| ["genuine", "comment"].contains(word))
        {
            unit_index += 1;
        }
        let Some(unit) = terms.get(unit_index) else {
            continue;
        };
        let before = &terms[..i];
        let strict = before.ends_with(&["under"]) || before.ends_with(&["less", "than"]);
        let explicit = strict
            || before.ends_with(&["≤"])
            || before.ends_with(&["at", "most"])
            || before.ends_with(&["max"])
            || before.ends_with(&["maximum"])
            || before.ends_with(&["max", "of"])
            || before.ends_with(&["maximum", "of"])
            || before.ends_with(&["no", "more", "than"])
            || before.last() == Some(&"at")
                && before[before.len().saturating_sub(6)..].contains(&"cap")
            || terms.get(i + 2) == Some(&"limit");
        if !explicit {
            continue;
        }
        if strict {
            number = number.saturating_sub(1);
        }
        let target = match unit.trim_matches(|ch: char| !ch.is_alphabetic()) {
            "word" | "words" => &mut budget.words,
            "token" | "tokens" => &mut budget.tokens,
            "finding" | "findings" => &mut budget.findings,
            _ => continue,
        };
        *target = Some(target.map_or(number, |previous| previous.min(number)));
    }
    let lower = request.to_lowercase();
    let style = lower
        .split_whitespace()
        .filter(|word| {
            !word.contains(['/', '_'])
                && !word
                    .chars()
                    .collect::<Vec<_>>()
                    .windows(2)
                    .any(|pair| matches!(pair[0], '.' | '-') && pair[1].is_alphanumeric())
        })
        .collect::<Vec<_>>()
        .join(" ");
    budget.brief = style.split_whitespace().any(|term| {
        matches!(
            term.trim_matches(|ch: char| !ch.is_alphabetic()),
            "brief" | "briefly"
        )
    });
    budget.no_enumeration = style.contains("no enumeration")
        || style.contains("without enumeration")
        || style.contains("without an enumeration")
        || style.contains("without audit")
        || style.contains("without an audit")
        || style.contains("no audit");
    if budget.words.is_none() && budget.tokens.is_none() && (budget.brief || budget.no_enumeration)
    {
        budget.words = Some(150);
    }
    (budget.words.is_some()
        || budget.tokens.is_some()
        || budget.findings.is_some()
        || budget.brief
        || budget.no_enumeration)
        .then_some(budget)
}

fn fits(text: &str, budget: &OutputBudget) -> bool {
    // UTF-8 bytes conservatively bound tokenizer output without a model-specific tokenizer.
    budget
        .words
        .is_none_or(|limit| text.split_whitespace().count() <= limit)
        && budget.tokens.is_none_or(|limit| text.len() <= limit)
}

/// Whether `text` fits the caller's word and token limits. The sidekick
/// planner's renderer uses it to trim flags only, keeping every other line.
pub fn fits_budget(text: &str, budget: &OutputBudget) -> bool {
    fits(text, budget)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_forms() {
        for (request, words, tokens) in [
            ("≤350 words", Some(350), None),
            ("under 600 words", Some(599), None),
            ("at most 600 words", Some(600), None),
            ("350-word limit", Some(350), None),
            ("max 1,000 tokens", None, Some(1000)),
            ("brief", Some(150), None),
            ("no enumeration", Some(150), None),
        ] {
            let budget = parse_budget(request).unwrap();
            assert_eq!((budget.words, budget.tokens), (words, tokens), "{request}");
        }
        assert!(parse_budget("Review all comments").is_none());
        assert!(parse_budget(
            "Review comments in docs/a-brief-note.md, src/brief.rs and docs/no-enumeration.md"
        )
        .is_none());
        assert_eq!(
            parse_budget("show at most three findings")
                .unwrap()
                .findings,
            Some(3)
        );
    }

    #[test]
    fn fits_counts_words_and_bytes() {
        let budget = parse_budget("at most 3 words").unwrap();
        assert!(fits_budget("one two three", &budget));
        assert!(!fits_budget("one two three four", &budget));
        let budget = parse_budget("max 5 tokens").unwrap();
        assert!(fits_budget("12345", &budget));
        assert!(!fits_budget("123456", &budget));
    }
}
